# vmbackup Documentation


## Table of Contents
1. [Overview](#overview)
2. [Usage](#usage)
3. [Installation](#installation)
   - [Prerequisites](#prerequisites)
   - [Dependencies](#dependencies)
   - [AppArmor Configuration](#apparmor-configuration-debianubuntu)
   - [Scheduling](#scheduling)
4. [Configuration](#configuration)
   - [Quick Setup Guide](#quick-setup-guide)
   - [Configuration Instances](#configuration-instances)
   - [Configuration Files Reference](#configuration-files-reference)
   - [Cloud Authentication (SharePoint)](#cloud-authentication-sharepoint)
   - [Unified Logging System](#unified-logging-system)
5. [VM State Handling](#vm-state-handling)
6. [Backup Types & Strategies](#backup-types--strategies)
7. [Checkpoint System](#checkpoint-system)
8. [Rotation Policies](#rotation-policies)
   - [Period ID Generation](#period-id-generation)
9. [Archive Chain Management](#archive-chain-management)
   - [Accumulate Archive Retention](#accumulate-archive-retention)
10. [Backup Lifecycle & Retention Management](#backup-lifecycle--retention-management)
    - [Automated Retention System](#automated-retention-system)
    - [Database Audit Trail](#database-audit-trail)
    - [On-Demand Cleanup (`--prune`)](#on-demand-cleanup---prune)
    - [Targeted Backup (`--vm`)](#targeted-backup---vm)
    - [Standalone Replication (`--replicate-only`)](#standalone-replication---replicate-only)
    - [Status Reports (`--status`)](#status-reports---status)
11. [Failure Detection & Self-Remediation](#failure-detection--self-remediation)
12. [Security & Permissions](#security--permissions)
    - [Permission Model](#permission-model)
    - [Access Groups](#access-groups)
    - [File Permissions Summary](#file-permissions-summary)
    - [TPM & BitLocker Key Security](#tpm--bitlocker-key-security)
    - [Config File Protection (conffiles)](#config-file-protection-conffiles)
13. [TPM Module Integration](#tpm-module-integration)
14. [SQLite Logging System](#sqlite-logging-system)
    - [Query Cookbook](#query-cookbook)
15. [Session Summary & Tracking](#session-summary--tracking)
16. [Email Reporting System](#email-reporting-system)
17. [Slack Notifications](#slack-notifications)
18. [Interrupt Recovery](#interrupt-recovery)
19. [File Inventory](#file-inventory)
    - [Backup Files](#backup-files)
20. [Replication Architecture](#replication-architecture)
    - [Local Replication](#local-replication-replication_local_modulesh)
    - [Cloud Replication](#cloud-replication-replication_cloud_modulesh)
    - [Transport Drivers](#transport-drivers-transportssh)
    - [Transport Function Contract](#transport-function-contract)
    - [Transport Metrics Contract](#transport-metrics-contract)
    - [Implementing a New Transport](#implementing-a-new-transport)
21. [Directory Structure Evolution: Three-Month Extrapolation](#directory-structure-evolution-three-month-extrapolation)
22. [Known Issues & Mitigations](#known-issues--mitigations)
    - [VirtIO discard_granularity & Windows TRIM Performance](#virtio-discard_granularity--windows-trim-performance)
    - [QEMU Agent Hang on FSTRIM Interruption](#qemu-agent-hang-on-fstrim-interruption)
    - [rclone Settings Outside vmbackup's Configuration](#rclone-settings-outside-vmbackups-configuration)
    - [Per-VM Mounts Under the Backup Path](#per-vm-mounts-under-the-backup-path)
    - [Mounts Inside an `accumulate` VM's Archives](#mounts-inside-an-accumulate-vms-archives)
    - [A VM Switched Away From `accumulate`](#a-vm-switched-away-from-accumulate)
    - [Backup Directories of VMs Gone From libvirt](#backup-directories-of-vms-gone-from-libvirt)
    - [sqlite3 Output Settings in `~/.sqliterc`](#sqlite3-output-settings-in-sqliterc)
23. [Exit Codes](#exit-codes)

---

## Overview

> **100% vibe coded. Could be %100 wrong.**
>
> Appropriate testing in any and all environments is required. Build your own confidence that the backups work.
>
> Backups are only as good as your restores. All backups are worthless if you cannot recover from them. **vmrestore** might be your answer.

vmbackup and vmrestore are two halves of one system, and as of 0.6.0 they ship together as a single package containing two binaries. vmbackup backs up — [vmrestore](vmrestore.md) restores. Both carry the same version, draw on one shared `lib/` of cross-tool helpers, and read from a single SQLite catalogue, so the two halves can no longer drift apart by accident. vmrestore still operates standalone for disaster recovery — it restores directly from the backup files even when the catalogue is unavailable.

**vmbackup** is a production-grade but production untested backup manager for libvirt/KVM virtual machines. It wraps `virtnbdbackup` (v2.28+) to provide:

- Incremental/full backup automation with checkpoint tracking
- Multi-state VM handling (running, shut off, paused)
- QEMU guest agent integration for application-consistent snapshots
- TPM state preservation for Windows BitLocker / Linux Secure Boot
- Automatic recovery from checkpoint corruption
- SQLite-based activity logging with structured event tables
- Email notifications after backup completion
- Archive chain preservation for point-in-time recovery
- Per-instance configuration for different environments
- Rotation policies (daily, weekly, monthly, accumulate, never)
- Accurate session tracking with separate counts for backed-up, excluded, skipped, and failed VMs
- Unified packaging with vmrestore — one install, one version, a shared SQLite catalogue
- Restore-session tracking in that catalogue, queryable with `vmbackup --status --restores`

vmbackup executes in a fixed sequence: load the configuration instance, verify dependencies, acquire the session lock and open a SQLite session. It then discovers all VMs via `virsh list` and applies exclude filters.

Each VM is processed in turn — policy and period boundary checks, five-phase state validation (VM state, checkpoint-chain continuity, directory analysis, state classification, and a validation summary), backup type decision (full, auto, or copy), optional FSTRIM via the QEMU agent, then `virtnbdbackup` execution with TPM backup if applicable. Every outcome is logged to SQLite.

After all VMs are processed, retention cleanup removes expired archives, replication syncs to local and cloud destinations, and a session summary is written. An email report is sent if configured.


---

## Usage

```
vmbackup <MODE> [OPTIONS]
```

Requires root. vmbackup runs as a systemd timer by default but can be invoked manually.

### Modes

Exactly one mode is required per invocation. Modes are mutually exclusive.

| Mode | Purpose |
|------|--------|
| `--run` | Start a backup session. Backs up all VMs (or those specified by `--vm`), applying each VM's retention as that VM is processed. A full run (no `--vm`) then checks for backup directories whose VM is no longer in libvirt and reclaims those that are due, and runs replication last (with `--vm`, replication is skipped). |
| `--prune <target>` | Remove backup data without running a backup. See [On-Demand Cleanup](#on-demand-cleanup---prune) for targets. |
| `--replicate-only [scope]` | Run replication without backing up. Scope: `local`, `cloud`, or `both` (default). Cannot combine with `--vm`. |
| `--status [report]` | Query backup history, restore history, failures, chain health, storage and policies. Read-only — no locks, no session. See [Status Reports](#status-reports---status). |
| `--cancel-replication` | Signal a running session to stop its replication phase. Backups in progress are not affected. Cannot combine with any other flag. Sent while no session runs, the signal is kept and stops the next run's replication (see the note below). |
| `--config-prune-removed` | Comment out configuration variables that have been removed from the codebase: `RETENTION_REQUIRE_REPLICATION` (removed in 0.6.3), and `OFFLINE_CHANGE_DETECTION_THRESHOLD`, `EMAIL_INCLUDE_REPLICATION` and `EMAIL_INCLUDE_DISK_SPACE` (removed in 0.5.5). Each live assignment becomes `# REMOVED in v<version> — was: <original line>`. Idempotent and reversible (lines are commented, not deleted). Operates on `default/` and all custom instances; skips `template/`. Use with `--dry-run` to preview. |
| `--cleanup-stale-manifests` | Remove leftover per-VM `chain-manifest.json` files. The chain-manifest subsystem was retired in 0.6.0 — the SQLite catalogue is now the single source of truth for chain state. Run automatically by the package on upgrade; idempotent and safe to re-run manually. |

### Options

| Option | Applies to | Description |
|--------|-----------|-------------|
| `--vm NAME` | `--run`, `--prune`, `--status` | Target specific VM(s), comma-separated. With `--run`, replication is skipped. With `--prune`, only a single VM name is accepted. With `--status`, selects a VM for `--status` (history) or `--status --chains` (detail). |
| `--dry-run` | `--run`, `--prune`, `--replicate-only`, `--config-prune-removed` | Preview without writing anything. A dry run changes no backup data and never touches a VM's runtime state — recovery actions, stale-lock housekeeping, and the pause a real run performs for an agent-less VM are all preview-only: they report what they *would* do. |
| `--config-instance NAME` | all modes | Load config from `config/NAME/` instead of `config/default/`. |
| `--yes`, `-y` | `--prune` | Skip confirmation prompt (for scripted use). |
| `--days N` | `--status` | Time window in days (default: 1 = today). |
| `--csv` | `--status` | CSV output with both raw and human-readable columns. |
| `--all-instances` | `--status` (sessions) | Show sessions from all config instances sharing the active database (default: scoped to `--config-instance`). |
| `--help`, `-h` | — | Show help and exit. |
| `--version` | — | Show version and exit. |

### Combination Rules

The following combinations are rejected at startup:

| Rejected combination | Reason |
|---------------------|--------|
| `--run` + `--prune` | Backup and cleanup are separate operations |
| `--run` + `--replicate-only` | Replication already runs as part of `--run` |
| `--replicate-only` + `--vm` | Replication operates on the entire backup path |
| `--prune` + `--replicate-only` | Separate operations |
| `--cancel-replication` + `--run` / `--prune` / `--replicate-only` / `--vm` / `--dry-run` | Cancel is a standalone signal — these five combinations are rejected |
| `--prune` + multiple VMs | Prune requires a single VM name |
| `--status` + `--run` | Status is read-only; backup is a separate operation |
| `--status` + `--prune` | Separate operations |
| `--status` + `--replicate-only` | Separate operations |
| `--vm` without `--run`, `--prune` or `--status` | `--vm` modifies a mode; it is not a mode itself |

> **Note:** `--cancel-replication` is meant to run on its own. Combining it with `--status` or `--config-prune-removed` is *not* rejected — the other mode runs first and the cancel signal is silently never sent. Always invoke `--cancel-replication` by itself.
>
> The signal is a flag file, `_state/cancel-replication`, written whether or not a session is running. A running session stops its replication and removes the flag at the end of its replication phase. With no session running the flag is kept: the next real run — a full `--run`, a `--run --vm` or a `--replicate-only` — skips its whole replication phase, local and cloud, and removes the flag, and that run's report still ends `OK`, because it recorded no replication. A `--dry-run` leaves the flag in place.

### Concurrency

A global PID lock (`$STATE_DIR/vmbackup.pid`) prevents concurrent vmbackup invocations. If a scheduled backup is already running, a manual invocation will fail with a clear error.

Each VM is additionally protected by a per-VM lock (`_state/locks/vmbackup-<vm>.lock`, where `<vm>` is the filesystem-safe form of the VM name) that is shared with [vmrestore](vmrestore.md), giving end-to-end mutual exclusion between the two tools: a backup and a restore of the same VM can never run at the same time. A scheduled backup that finds a restore in progress skips that VM — reported once as skipped, not counted as a failure. Every cleanup path treats a lock held by a live vmbackup, vmrestore, or virtnbdbackup process as legitimate; a lock is only ever reaped once its owning process is dead.

### Examples

```bash
# Full backup (all VMs, default config)
sudo vmbackup --run

# Single VM
sudo vmbackup --run --vm web

# Multiple VMs
sudo vmbackup --run --vm web,db,mail

# Preview without writing anything
sudo vmbackup --run --dry-run

# Named config instance
sudo vmbackup --run --config-instance prod

# Preview with named config
sudo vmbackup --run --config-instance test --dry-run

# Show backup inventory
sudo vmbackup --prune list

# Single VM inventory
sudo vmbackup --prune list --vm myvm

# Remove archived chains for a VM
sudo vmbackup --prune archives --vm myvm

# Preview archive removal
sudo vmbackup --prune archives --dry-run

# Remove everything for a VM (destructive)
sudo vmbackup --prune all --vm myvm --yes

# Replication only (both local + cloud)
sudo vmbackup --replicate-only

# Preview local replication only
sudo vmbackup --replicate-only local --dry-run

# Cancel replication on a running session
sudo vmbackup --cancel-replication

# Status reports (read-only — no locks, no session)
sudo vmbackup --status                           # Today's sessions
sudo vmbackup --status --days 7                  # Last 7 days
sudo vmbackup --status --vm web                  # VM backup history
sudo vmbackup --status --failures --days 30      # Failures last 30 days
sudo vmbackup --status --replication --days 7    # Replication status
sudo vmbackup --status --chains                  # Chain health overview
sudo vmbackup --status --chains --vm web         # Chain detail for one VM
sudo vmbackup --status --storage                 # Storage per VM
sudo vmbackup --status --policies                # Rotation policy summary
sudo vmbackup --status --restores --days 30      # Restore history (from vmrestore)
sudo vmbackup --status --failures --csv          # CSV export
sudo vmbackup --status --all-instances --days 7  # Sessions across all instances
```

---

## Installation

### Prerequisites

vmbackup is a wrapper around [virtnbdbackup](https://github.com/abbbi/virtnbdbackup) — it **will not function without it**. Install virtnbdbackup before vmbackup. See [Dependencies](#dependencies) for the full list of required and optional packages.

### From .deb Package (Debian / Ubuntu)

Download the latest `.deb` from [Releases](https://github.com/doutsis/vmbackup/releases):

```bash
# Download the latest vmbackup_<version>_all.deb from the Releases page, then:
sudo apt install ./vmbackup_*_all.deb
```

The single `.deb` installs **both** `vmbackup` and `vmrestore`. When upgrading from a standalone `vmrestore` install, the old package is removed automatically — the package declares `Provides`/`Replaces`/`Conflicts: vmrestore`.

### From Source

```bash
git clone https://github.com/doutsis/vmbackup.git
cd vmbackup
```

**Option 1 — Build .deb package (Debian / Ubuntu):**

```bash
make package
sudo apt install ./build/vmbackup_*.deb
```

**Option 2 — Direct install (any distro):**

```bash
sudo make install
```

Both methods install to `/opt/vmbackup/` and set up:
- `vmbackup` **and** `vmrestore` commands in PATH (symlinks in `/usr/local/bin/` to `vmbackup.sh` and `vmrestore.sh`)
- AppArmor snippet for virtnbdbackup socket access
- systemd service and timer units (enabled but **not started** — see below)
- `root:backup` ownership with `750`/`640` permissions

> **Systemd timer:** The installer enables `vmbackup.timer` so it activates on next boot, but does not start it immediately. To begin scheduled backups now:
> ```bash
> sudo systemctl start vmbackup.timer    # daily at 1:00 AM
> ```
> The timer status shows the next scheduled run:
> ```bash
> systemctl status vmbackup.timer
> ```

### Manual Installation

> The packaged install (`.deb`) and `make install` both create the `backup` group, apply `root:backup` ownership, and bootstrap the runtime directories. The manual steps below reproduce that model explicitly — omitting the group/ownership/runtime-directory steps will leave the tree inconsistent with the [Security & Permissions](#security--permissions) model (group-based read access will not work, and `/var/log/vmbackup` / `/run/vmbackup` will be missing).

```bash
# Clone the repository
git clone https://github.com/doutsis/vmbackup.git /opt/vmbackup

# Create symlinks for both commands
sudo ln -sf /opt/vmbackup/vmbackup.sh /usr/local/bin/vmbackup
sudo ln -sf /opt/vmbackup/vmrestore.sh /usr/local/bin/vmrestore

# Create the backup group and apply the root:backup ownership model
sudo groupadd --system backup 2>/dev/null || true
sudo chown -R root:backup /opt/vmbackup
sudo chmod 750 /opt/vmbackup

# Bootstrap the runtime log/run directories (root:backup, 750)
sudo mkdir -p /var/log/vmbackup /var/log/vmrestore /run/vmbackup
sudo chown root:backup /var/log/vmbackup /var/log/vmrestore /run/vmbackup
sudo chmod 750 /var/log/vmbackup /var/log/vmrestore /run/vmbackup

# Install AppArmor snippet (Debian/Ubuntu only)
sudo cp /opt/vmbackup/apparmor/libvirt-qemu.local \
  /etc/apparmor.d/local/abstractions/libvirt-qemu
for f in /etc/apparmor.d/libvirt/libvirt-*; do
  [[ "$f" == *.files || "$(basename "$f")" == "TEMPLATE.qemu" ]] && continue
  sudo apparmor_parser -r "$f"
done

# Install systemd timer
sudo cp /opt/vmbackup/systemd/vmbackup.service /etc/systemd/system/
sudo cp /opt/vmbackup/systemd/vmbackup.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now vmbackup.timer

# Initial configuration — the clone already ships config/default/; just edit it
nano /opt/vmbackup/config/default/vmbackup.conf
```

> **Dependencies are not installed by these steps.** The manual path (like `make install`) installs vmbackup files only — provision the prerequisites from the [Dependencies](#dependencies) table separately.

### Dependencies

| Tool | Package | Required | Notes |
|------|---------|----------|-------|
| `virtnbdbackup` | [virtnbdbackup](https://github.com/abbbi/virtnbdbackup) ≥2.28 | **Yes** | The backup engine that vmbackup wraps |
| `bash` | `bash` ≥5.0 | **Yes** | |
| `virsh` | `libvirt-daemon-system` | **Yes** | Libvirt VM management |
| `qemu-img` | `qemu-utils` | **Yes** | Disk image operations |
| `sqlite3` | `sqlite3` | **Yes** | Activity logging database |
| `jq` | `jq` | **Yes** | JSON parsing |
| `ionice` | `util-linux` | **Yes** | I/O priority control |
| `swtpm` | `swtpm` | For TPM VMs | Software TPM emulation |
| QEMU Guest Agent | `qemu-guest-agent` (in guest) | For online VMs | Filesystem quiescing and FSTRIM |
| `msmtp` | `msmtp` | For email reports | Email notifications |
| `rsync` | `rsync` | For replication | Local replication sync |
| `rclone` | `rclone` | For cloud replication | Cloud replication |
| `curl` | `curl` | For Slack notifications | Webhook POST |

The **`.deb` package** declares all required packages as Debian dependencies, including `virtnbdbackup` (≥2.28) — `dpkg -i` fails on missing dependencies (leaving the package unconfigured until they are installed), while `sudo apt install ./vmbackup_*_all.deb` resolves and installs them automatically. (Essential system tools such as `util-linux` are present on every Debian install and are not declared.) **`make install` installs the vmbackup files only** — it does not run a package manager, so on the source-install path you must provision every prerequisite yourself (see the table above), installing `virtnbdbackup` from your distro's package manager or directly from the [virtnbdbackup project](https://github.com/abbbi/virtnbdbackup?tab=readme-ov-file#installation).

Development and testing has been done on Debian 13 with virtnbdbackup 2.28 from Debian's repository.

### User & Group Setup

vmbackup runs as **root** via systemd and enforces an EUID check at startup — it will refuse to run unprivileged because every step (libvirt checkpoint manipulation, virtnbdbackup NBD sockets, TPM state read, BACKUP_PATH writes under restrictive umask) needs root. This is asymmetric with [vmrestore](vmrestore.md#privilege-model), which deliberately allows non-root invocation for read-only listings, metadata dumps, and disk extraction into user-writable paths — a deliberate concession to disaster-recovery workflows that may run on a recovery laptop without sudo configured.

No special user account is needed for backup operations. However, non-root users who need to interact with backups or VMs should be added to the appropriate groups:

| Group | Purpose | Who needs it | Command |
|-------|---------|-------------|----------|
| `backup` | Read access to backup data, logs, configs, and scripts under `BACKUP_PATH` and `/opt/vmbackup/` | Any user who browses backups or checks logs | `sudo usermod -aG backup <username>` |
| `libvirt` | Read-only access to libvirt/virsh (VM listing, status, domain info) | Any user who needs `virsh list`, `virsh dominfo` | `sudo usermod -aG libvirt <username>` |

```bash
# Example: grant both groups to a user
sudo usermod -aG backup,libvirt myuser
# Log out and back in (or: newgrp backup) for group membership to take effect
```

The `backup` group (GID 34) is a standard Debian system group. The `.deb` package creates it if it doesn't exist. The `libvirt` group is created by the `libvirt-daemon-system` package.

> **Note:** Group membership changes require a new login session. Running `newgrp backup` in an existing shell applies the group for that shell only.


### AppArmor Configuration (Debian/Ubuntu)

On Debian/Ubuntu systems with AppArmor enabled, QEMU is restricted from creating virtnbdbackup's NBD sockets in `/var/tmp/` by default. This causes backups to fail with:

```
Failed to bind socket to /var/tmp/virtnbdbackup.XXXX: Permission denied
```

**Detection:** `vmbackup.sh` detects a missing AppArmor override during `check_dependencies()` and logs an error with remediation commands. The run itself continues, but backups of running VMs will fail at NBD socket creation until the override is installed.

**Fix via .deb package (recommended):**

The `.deb` package installs the AppArmor snippet automatically to `/etc/apparmor.d/local/abstractions/libvirt-qemu` and reloads all libvirt VM profiles during `postinst`. No manual action is required when installing via the package.

**Manual fix:**
```bash
sudo mkdir -p /etc/apparmor.d/local/abstractions
echo '# Allow virtnbdbackup NBD sockets (installed by vmbackup)
/var/tmp/virtnbdbackup.* rwk,' | sudo tee /etc/apparmor.d/local/abstractions/libvirt-qemu

# Reload all libvirt VM profiles
for f in /etc/apparmor.d/libvirt/libvirt-*; do
  [[ "$f" == *.files || "$(basename "$f")" == "TEMPLATE.qemu" ]] && continue
  sudo apparmor_parser -r "$f"
done
```

> **Note:** If `VIRTNBD_SCRATCH_DIR` is changed from the default `/var/tmp`, the AppArmor rule path must match.


### Scheduling

The backup script is scheduled via a **systemd timer** which is installed and enabled automatically by the `.deb` package or `make install`. The default timer runs daily at 1:00 AM.

The service has a default timeout of 12 hours (`TimeoutStartSec=43200`). If a backup run exceeds this, systemd will terminate it. The report of such a run says that it did not finish and was stopped (see [Email Format](#email-format)). Monitor your backup durations and increase this value with `sudo systemctl edit vmbackup.service` if needed.

#### Installed systemd Timer

`/lib/systemd/system/vmbackup.timer`:
```ini
[Unit]
Description=VM Backup Timer
Documentation=https://github.com/doutsis/vmbackup

[Timer]
# Run daily at 1:00 AM, with up to 5 minutes random delay to avoid thundering herd
OnCalendar=*-*-* 01:00:00
Persistent=true
RandomizedDelaySec=300

[Install]
WantedBy=timers.target
```

#### Installed systemd Service

`/lib/systemd/system/vmbackup.service`:
```ini
[Unit]
Description=VM Backup Service
Documentation=https://github.com/doutsis/vmbackup
After=libvirtd.service
Requires=libvirtd.service

[Service]
Type=oneshot
ExecStart=/opt/vmbackup/vmbackup.sh --run
# Uses the 'default' config instance at /opt/vmbackup/config/default/
# To use a different config instance:
#   sudo systemctl edit vmbackup.service
# Then add:
#   [Service]
#   ExecStart=
#   ExecStart=/opt/vmbackup/vmbackup.sh --run --config-instance myinstance
TimeoutStartSec=43200
Nice=10
IOSchedulingClass=best-effort
IOSchedulingPriority=5

# Security: restrict file creation permissions
# Dirs → 750 (rwxr-x---), Files → 640 (rw-r-----)
# Belt-and-suspenders with umask 027 in vmbackup.sh itself.
UMask=0027

# Logging goes to journald (accessible via: journalctl -u vmbackup.service)
StandardOutput=journal
StandardError=journal
SyslogIdentifier=vmbackup

[Install]
WantedBy=multi-user.target
```

#### Managing the Timer

```bash
# Check timer status
systemctl list-timers vmbackup.timer

# Manual run
sudo systemctl start vmbackup.service

# View logs
journalctl -u vmbackup.service -n 100
```


---

## Configuration

### Quick Setup Guide

After installing the `.deb` package, the `config/default/` directory contains **template configuration** with safe defaults (features disabled, placeholder values). You must configure at minimum `vmbackup.conf` before running backups.

The steps below configure the `default` instance. vmbackup supports multiple **config instances** — isolated sets of configuration for different environments (e.g., `production`, `test`, `dr`). To create additional instances, copy `config/template/` to a new directory and configure it independently. See [Configuration Instances](#configuration-instances) for full details.

#### Step 1: Configure vmbackup.conf (Required)

```bash
sudo nano /opt/vmbackup/config/default/vmbackup.conf
```

**Minimum settings to review for a real deployment:**

| Setting | What to set | Example |
|---------|-------------|---------|
| `BACKUP_PATH` | Directory where backups are stored (must exist — see below) | `/mnt/backup/vms/` |
| `LOG_LEVEL` | Verbosity: `ERROR`, `WARN`, `INFO`, `DEBUG` | `INFO` |

> `LOG_LEVEL` has a runtime default (`INFO`) and can be left alone. `BACKUP_PATH` cannot: the shipped `config/default/vmbackup.conf` sets the placeholder `/path/to/backups/`, which does not exist — and because the config file sets a value, the runtime fallback never applies. The first run aborts at the pre-flight destination check until you point `BACKUP_PATH` at a real directory.

#### BACKUP_PATH Setup

vmbackup does **not** create `BACKUP_PATH` — it must exist before the first run. If the directory is missing, vmbackup exits with an error (`Backup path does not exist`).

```bash
sudo mkdir -p /mnt/backup/vms
```

On first run, vmbackup automatically applies the correct ownership and permissions via `ensure_backup_path_sgid()`:

| Property | Value | Meaning |
|----------|-------|---------|
| Owner | `root:backup` | Root writes backups; `backup` group members can read |
| Mode | `2750` | `rwxr-x---` with **SGID** bit set |
| SGID effect | Group inheritance | All subdirectories and files created under `BACKUP_PATH` automatically inherit the `backup` group |

This means:
- **You only need to `mkdir`** — vmbackup handles ownership and permissions automatically
- All VM backup directories, state files, logs, and chain data inherit `backup` group via SGID
- Users in the `backup` group can browse and read all backup data without `sudo`
- The `_state/` directory (SQLite DB, logs, temp files) is created under `BACKUP_PATH` with the same inherited permissions
- **Exception:** TPM private keys (`tpm-state/`) have SGID stripped and are locked to `root:root 600`

> **NFS mounts:** If `BACKUP_PATH` is on NFS with `root_squash` (the default), root is mapped to `nobody` and cannot set ownership. Either export with `no_root_squash` or pre-set the directory ownership on the NFS server.

**Optional but recommended settings to review:**
- `DEFAULT_ROTATION_POLICY` — default retention policy for all VMs (`monthly` is the default)
- `RETENTION_MONTHS` / `RETENTION_WEEKS` / `RETENTION_DAYS` — how many periods to keep
- `PROCESS_PRIORITY`, `IO_PRIORITY_CLASS`, `IO_PRIORITY_LEVEL` — resource usage tuning
- `ENABLE_FSTRIM` — trim VM disks before backup (reduces size, requires QEMU guest agent). Enabled by default.
- `FSTRIM_MINIMUM` — minimum TRIM extent (bytes). Default `1048576` (1 MiB). Linux only; Windows ignores this.
- `FSTRIM_EXCLUDE_FILE` — file containing VM name patterns to exclude from FSTRIM
- `ENABLE_AUTO_RECOVERY_ON_CHECKPOINT_CORRUPTION` — set to `"yes"` (the default) for unattended self-healing. It governs real checkpoint corruption only: a gap in the checkpoint sequence, a chain missing from a backup folder that still holds other files of an earlier backup, or stale checkpoint files in a folder that still holds the chain's backup data. The start of a new chain — a new period, a shut-off VM whose disks changed, a backup folder that is missing or empty — is not corruption and goes ahead under every value, with one INFO line; only in the retry after a failed backup attempt do `"warn"` and `"no"` behave as before: it is still reported as a broken checkpoint chain and its cleanup is refused. See [Configuration Options for Recovery](#configuration-options-for-recovery).

Most settings have sensible defaults baked into `vmbackup.sh` — the config file only needs to contain values you want to **override**.

#### Step 2: Configure vm_overrides.conf (Optional)

```bash
sudo nano /opt/vmbackup/config/default/vm_overrides.conf
```

Set per-VM rotation policies if you want different VMs to have different retention:

```bash
declare -gA VM_POLICY
VM_POLICY["critical-db"]="accumulate"    # Former-policy backups may be auto-removed; archived chains too if ACCUMULATE_RETAIN_POINTS is set
VM_POLICY["dev-sandbox"]="daily"         # Short retention
VM_POLICY["template-vm"]="never"         # Not backed up; its backups may still be auto-removed
```

If you have no per-VM overrides, leave this file as-is.

#### Step 3: Configure exclude_patterns.conf (Optional)

```bash
sudo nano /opt/vmbackup/config/default/exclude_patterns.conf
```

Add glob patterns to exclude VMs by name:

```bash
EXCLUDE_PATTERNS+=("test-*")        # Exclude all test VMs
EXCLUDE_PATTERNS+=("*-template")    # Exclude template VMs
```

Leave empty (`EXCLUDE_PATTERNS=()`) to back up all VMs.

Excluding a VM stops its backups but does not keep the ones it already has. A VM a pattern matches is treated as rotation policy `never`, whatever policy it is otherwise given, so its existing backups are deleted automatically once they are `RETENTION_ORPHAN_MAX_AGE_DAYS` (default 90) days old, the last one included — see [Tier 2](#tier-2-orphaned-policy-retention-age-based) for how a backup folder's age is counted, and [Stranded `accumulate` chains](#stranded-accumulate-chains) for a VM excluded while on `accumulate`. To keep them, copy them outside `BACKUP_PATH` before then.

#### Step 4: Configure email.conf (Optional)

```bash
sudo nano /opt/vmbackup/config/default/email.conf
```

**Prerequisites:** `msmtp` must be installed and configured at `/etc/msmtprc`.

| Setting | What to set |
|---------|-------------|
| `EMAIL_ENABLED` | `"yes"` to enable email reports |
| `EMAIL_RECIPIENT` | Your alert email address |
| `EMAIL_SENDER` | Must match your SMTP config |

Other settings control conditional sending (success-only, failure-only, etc.) and what data to include in reports. See the file comments for details.

#### Step 5: Configure replication_local.conf (Optional)

```bash
sudo nano /opt/vmbackup/config/default/replication_local.conf
```

Configures rsync-based replication to local/NAS/remote storage after backups complete.

**To enable local replication:**
1. Set `REPLICATION_ENABLED="yes"`
2. Configure at least one destination:
   - Set `DEST_1_ENABLED="yes"`
   - Set `DEST_1_PATH` to your replication target (local mount, NFS, etc.)
   - Choose `DEST_1_TRANSPORT`: `local` (rsync to any mounted path — local disk, NFS, virtiofs, pre-mounted CIFS). Additional transports can be added by implementing the [transport contract](#transport-function-contract).
3. For SSH transport, also set `DEST_N_HOST`, `DEST_N_USER`, `DEST_N_PORT`, `DEST_N_SSH_KEY`

If you don't need local replication, set `REPLICATION_ENABLED="no"` (this is the template default). Individual destinations can be toggled with `DEST_N_ENABLED` when the master switch is on.

#### Step 6: Configure replication_cloud.conf (Optional)

```bash
sudo nano /opt/vmbackup/config/default/replication_cloud.conf
```

Configures rclone-based replication to cloud storage (SharePoint, Backblaze B2, etc.).

**To enable cloud replication:**
1. Install rclone: `sudo apt install rclone`
2. Configure an rclone remote: `rclone config` (or use `sharepoint_auth.sh` for SharePoint)
3. Set `CLOUD_REPLICATION_ENABLED="yes"`
4. Configure a cloud destination:
   - Set `CLOUD_DEST_1_ENABLED="yes"`
   - Set `CLOUD_DEST_1_REMOTE` to your rclone remote name (e.g., `sharepoint:`)
   - Set `CLOUD_DEST_1_PATH` to the destination folder

See the [Cloud Authentication (SharePoint)](#cloud-authentication-sharepoint) section for SharePoint-specific setup.

If you don't need cloud replication, set `CLOUD_REPLICATION_ENABLED="no"` (this is the template default). Individual destinations can be toggled with `CLOUD_DEST_N_ENABLED` when the master switch is on.

#### Step 7: Test and Verify

```bash
# Dry run to verify configuration (no backups performed)
sudo vmbackup --run --dry-run

# Check the systemd timer is active
systemctl list-timers vmbackup.timer

# View upcoming schedule
systemctl status vmbackup.timer
```

#### Changing the Systemd Schedule or Config Instance

The systemd timer runs daily at 01:00 by default. To change the schedule or use a different config instance:

```bash
# Create a systemd override
sudo systemctl edit vmbackup.timer    # For schedule changes
sudo systemctl edit vmbackup.service  # For config instance changes
```

**To change the config instance**, add to the service override:

```ini
[Service]
ExecStart=
ExecStart=/opt/vmbackup/vmbackup.sh --run --config-instance production
```

**To change the schedule**, add to the timer override:

```ini
[Timer]
OnCalendar=
OnCalendar=*-*-* 02:30:00
```

#### Creating Additional Config Instances

To run multiple backup configurations (e.g., different schedules for different VM groups):

```bash
# Copy the template to a new instance
sudo cp -r /opt/vmbackup/config/template /opt/vmbackup/config/production

# Edit the new instance
sudo nano /opt/vmbackup/config/production/vmbackup.conf

# Test it
sudo vmbackup --run --config-instance production --dry-run
```

### Configuration Instances

Configuration instances provide complete isolation between different backup environments. Each instance has its own set of configuration files, allowing different settings for production, test, disaster recovery, or other purposes.

#### Instance Selection

| Command | Config Used |
|---------|-------------|
| `./vmbackup.sh --run` | `config/default/` |
| `./vmbackup.sh --run --config-instance test` | `config/test/` |
| `./vmbackup.sh --run --config-instance myinstance` | `config/myinstance/` |

#### Directory Structure

```
config/
├── default/                      # Default configuration (customize after install)
│   ├── vmbackup.conf                 # Main settings + replication order
│   ├── vm_overrides.conf             # Per-VM rotation policies
│   ├── exclude_patterns.conf         # Glob patterns to exclude VMs
│   ├── fstrim_exclude.conf           # VM patterns to exclude from FSTRIM
│   ├── email.conf                    # Email notification settings
│   ├── slack.conf                    # Slack notification settings
│   ├── replication_local.conf        # Local/NAS replication destinations
│   └── replication_cloud.conf        # Cloud replication destinations
│
├── test/                         # EXAMPLE user-created instance (not shipped —
│   ├── vmbackup.conf             #   create with: cp -r config/template config/test)
│   ├── vm_overrides.conf
│   ├── exclude_patterns.conf
│   ├── fstrim_exclude.conf
│   ├── email.conf
│   ├── slack.conf
│   ├── replication_local.conf
│   └── replication_cloud.conf
│
└── template/                     # Template for creating new instances
    ├── vmbackup.conf                 # Full documentation of all options
    ├── vm_overrides.conf
    ├── exclude_patterns.conf
    ├── fstrim_exclude.conf
    ├── email.conf
    ├── slack.conf
    ├── replication_local.conf
    └── replication_cloud.conf
```

Only `default/` and `template/` ship with the package — any other instance directory is created by you, by copying `template/`.

#### Creating a New Instance

```bash
# Copy template to new instance
cp -r config/template config/production

# Edit the new instance
nano config/production/vmbackup.conf

# Use the new instance
./vmbackup.sh --run --config-instance production
```

### Configuration Files Reference

All config files are self-documenting — `config/template/` contains every setting with inline comments. Only settings you want to override need to be present; omitted settings use code defaults. This section highlights groupings, gotchas, and non-obvious interactions.

#### vmbackup.conf — Main Settings

| Setting | Default | Description |
|---------|---------|-------------|
| `BACKUP_PATH` | *(required)* | Backup root directory. Must exist before first run (`mkdir -p`). SGID applied automatically on first run. |
| `DISK_ABORT_PCT` | `20` | Pre-flight aborts if free space on `BACKUP_PATH` drops below this percent. `0` disables the percent abort. |
| `DISK_WARN_PCT` | `30` | Pre-flight logs a warning (does not abort) if free space drops below this percent. `0` disables. |
| `DISK_ABORT_GB` | `10` | Pre-flight aborts if absolute free space drops below this many GB. `0` disables the GB abort. Either threshold can fire independently. |
| `DISK_WARN_GB` | `50` | Pre-flight warns if absolute free space drops below this many GB. `0` disables. |
| `PROCESS_PRIORITY` | `10` | CPU nice: −20 (highest) to 19 (lowest) |
| `IO_PRIORITY_CLASS` | `2` | ionice class: 1=realtime, 2=best-effort, 3=idle |
| `IO_PRIORITY_LEVEL` | `5` | 0–7 within class (0=highest) |
| `VIRTNBD_COMPRESS_LEVEL` | `4` | LZ4 level. 1–2=fast (~1000 MiB/s), 3–16=HC (~50 MiB/s). See gotchas. |
| `DEFAULT_ROTATION_POLICY` | `monthly` | `daily` / `weekly` / `monthly` / `accumulate` / `never`. `never`=excluded from backup. A value outside this list is reported, VMs inheriting it are backed up under `accumulate`, and no retention tier removes their backups until the value is corrected — see [Unrecognised rotation policy values](#unrecognised-rotation-policy-values). |
| `RETENTION_DAYS` | `7` | Periods kept under `daily` policy |
| `RETENTION_WEEKS` | `4` | Periods kept under `weekly` policy |
| `RETENTION_MONTHS` | `3` | Periods kept under `monthly` policy |
| `RETENTION_ORPHAN_ENABLED` | `true` | Age-based cleanup of orphaned period dirs, and of the chain a change away from `accumulate` strands; also switches the reclaim of [backup directories whose VM is not in libvirt](#backup-directories-whose-vm-is-not-in-libvirt) on or off. See gotchas. |
| `RETENTION_ORPHAN_MAX_AGE_DAYS` | `90` | Orphans this many days old or more are eligible for deletion, age running from their last recorded successful backup (see [Tier 2](#tier-2-orphaned-policy-retention-age-based)); a stranded `accumulate` chain's age runs from the change instead (see [Stranded `accumulate` chains](#stranded-accumulate-chains)). Plays no part in the reclaim of a backup directory whose VM is not in libvirt (see `RETENTION_ORPHAN_DIR_GRACE_DAYS`) |
| `RETENTION_ORPHAN_MIN_AGE_DAYS` | `7` | Safety buffer before eligible. Plays no part in the reclaim of a backup directory whose VM is not in libvirt (see `RETENTION_ORPHAN_DIR_GRACE_DAYS`) |
| `RETENTION_ORPHAN_DRY_RUN` | `false` | Log actions but don't delete. Honoured for every VM — one the run backs up, skips or excludes — for orphaned period dirs and a stranded `accumulate` chain alike, and by the reclaim of a backup directory whose VM is not in libvirt, for its period folders and for what vmbackup wrote at the top of the directory. It does not stop the removal of empty period dirs (no `*.data` file, no `.archives/`), count-based retention, or the `ACCUMULATE_RETAIN_POINTS` cap |
| `RETENTION_ORPHAN_DIR_GRACE_DAYS` | `7` | Days a backup directory whose VM is no longer in libvirt is reported with a countdown before every period folder in it is reclaimed, whatever its age, together with what vmbackup itself wrote at the top of the directory (an `accumulate` VM's whole chain and its `.archives/` included); what vmbackup did not write is kept. A whole number from 1 to 999999. See [Backup Directories Whose VM Is Not in libvirt](#backup-directories-whose-vm-is-not-in-libvirt) |
| `RETENTION_REQUIRE_REPLICATION` | *(removed in 0.6.3)* | No longer used: retention never consults replication (see [Retention and Replication](#retention-and-replication)). A value still set, in `vmbackup.conf` or in the environment, is ignored, and each run logs one INFO line saying so; `sudo vmbackup --config-prune-removed` comments it out of every config instance's files. |
| `ACCUMULATE_WARN_DEPTH` | `100` | Warn when chain depth exceeds this (template recommends `30`) |
| `ACCUMULATE_HARD_LIMIT` | `365` | Force archive at this depth (template recommends `60`) |
| `ACCUMULATE_RETAIN_POINTS` | *(unset — unlimited)* | Caps the restore points an `accumulate` VM keeps in total, its live chain plus its archived chains; beyond the cap, retention removes whole archived chains, oldest first, and leaves the live chain alone. Recommended for any install with `accumulate` VMs (the template shows `180`). A whole number of at least 1. See [Accumulate Archive Retention](#accumulate-archive-retention). |
| `CHECKPOINT_FORCE_FULL_ON_DAY` | `1` | Day of month on which a full backup is forced, but only for a VM whose backup folder does not already hold a `clean` chain with backup data (see [Validation States](#validation-states)); a VM whose folder does is not forced to a full that day, so a healthy chain is not reset |
| `CHECKPOINT_HEALTH_CHECK` | `yes` | Validate checkpoint chain integrity before backup |
| `LOG_LEVEL` | `INFO` | `ERROR` / `WARN` / `INFO` / `DEBUG`. Controls stderr only; log file always gets everything. |
| `MAX_RETRIES` | `3` | Retry failed VM backups (0=disable). Retries convert incremental→full. |
| `VIRTNBD_SCRATCH_DIR` | `/var/tmp` | Temp directory for NBD operations. At the end of every session vmbackup deletes the regular files directly in it whose names contain `virtnbdbackup` or `vmbackup`; a `--dry-run` deletes none and logs, at debug level, each one a real run would delete |
| `ENABLE_FSTRIM` | `true` | Pre-backup TRIM via QEMU guest agent |
| `FSTRIM_MINIMUM` | `1048576` | Minimum TRIM extent bytes. Linux only; Windows ignores this. |
| `FSTRIM_TIMEOUT` | `300` | Linux guest FSTRIM timeout (seconds) |
| `FSTRIM_WINDOWS_TIMEOUT` | `600` | Windows guest FSTRIM timeout (seconds) |
| `FSTRIM_EXCLUDE_FILE` | `fstrim_exclude.conf` | File of VM name patterns to skip |
| `SKIP_OFFLINE_UNCHANGED_BACKUPS` | `true` | When `true`, skip offline VMs whose disk files have not been modified since the last backup. When `false`, offline VMs are backed up unconditionally on every run. |
| `ENABLE_AUTO_RECOVERY_ON_CHECKPOINT_CORRUPTION` | `yes` | What to do about real checkpoint corruption — a gap in the checkpoint sequence, a chain missing from a backup folder that still holds other files of an earlier backup, or stale checkpoint files in a folder that still holds the chain's backup data: `yes`=self-heal, `warn`=log remediation steps but fail, `no`=fail immediately. The start of a new chain (a new period, a shut-off VM whose disks changed, a backup folder that is missing or empty) is not corruption and goes ahead under all three values, with one INFO line; only in the retry after a failed backup attempt do `warn` and `no` behave as before: it is still reported as a broken checkpoint chain and its cleanup is refused. See [Configuration Options for Recovery](#configuration-options-for-recovery). |
| `REPLICATION_ORDER` | `simultaneous` | `simultaneous` / `local_first` / `cloud_first` |
| `STATE_BACKUP_KEEP_DAYS` | `90` | Days to keep daily `_state/` snapshots |
| `LOG_KEEP_DAYS` | `30` | Days to keep log files (0=disable) |
| `LOG_MAX_BYTES` | `52428800` (50 MiB) | Size cap for the central `vmbackup.log` / `vmprune.log` before rotation. Oversized file is rolled to `<name>.<epoch>` and aged out via `LOG_KEEP_DAYS`. See [Log Retention & Cleanup](#log-retention--cleanup). |

> **Settings documented in specialist sections.** A few real, code-backed knobs live with their feature rather than in this table: `BITLOCKER_KEY_EXTRACTION` and `BITLOCKER_EXEC_TIMEOUT` (see [TPM Module Integration](#tpm-module-integration)), and the full log-rotation behaviour around `LOG_MAX_BYTES` (see [Log Retention & Cleanup](#log-retention--cleanup)). They are valid in `vmbackup.conf` even though they are detailed elsewhere.

**I/O priority profiles** (tested estimates for typical VM workloads):

| Profile | CPU | I/O Class | I/O Level | Speed | Use Case |
|---------|-----|-----------|-----------|-------|----------|
| Minimal Impact | 19 | 3 (idle) | — | ~1–3 MB/s | Production hours |
| Balanced | 10 | 2 | 5 | ~15–30 MB/s | Default |
| Normal | 0 | 2 | 4 | ~50–80 MB/s | Dedicated window |
| Maximum | −10 | 1 | 4 | ~200+ MB/s | Emergency/DR |

**Gotchas:**

- **LZ4 level 0** is broken in virtnbdbackup ≤2.28 — vmbackup detects this and bumps to 1. Fast mode (1–2) and HC mode (3–16) produce virtually identical compression ratios for VM disk data (~1.30× vs ~1.31×), but HC is ~15× slower.
- **Orphan retention** — when a VM's rotation policy changes (e.g. weekly→monthly), old period directories become "orphaned" and invisible to count-based retention. The `RETENTION_ORPHAN_*` settings provide age-based cleanup, of those directories and of the chain a change away from `accumulate` strands (see [Stranded `accumulate` chains](#stranded-accumulate-chains)); `RETENTION_ORPHAN_ENABLED` and `RETENTION_ORPHAN_DIR_GRACE_DAYS` also govern the reclaim of a backup directory whose VM is no longer in libvirt, which reads no age (see [Backup Directories Whose VM Is Not in libvirt](#backup-directories-whose-vm-is-not-in-libvirt)). To preview what it would remove from period directories: `sudo vmbackup --run --dry-run` previews it for the VMs the run skips (shut off, disks unchanged) or excludes, but never reaches the cleanup that follows a successful backup; `RETENTION_ORPHAN_DRY_RUN=true` makes the cleanup log instead of delete for every VM, one the run backs up, skips or excludes. A stranded `accumulate` chain differs on the first count only: `--dry-run` previews it for every VM, one the run backs up included. For a backup directory whose VM is not in libvirt, the `--dry-run` preview names each such directory with its countdown and, on a night one is due, each folder a real run would remove and, in one line, what vmbackup wrote at the top of the directory that would go with them; `RETENTION_ORPHAN_DRY_RUN=true` makes its reclaim log instead of delete as well, and keeps the directory due, so it is previewed again each night until the setting is turned off. `RETENTION_ORPHAN_DRY_RUN=true` does not stop the removal of empty period directories (no `*.data` file, no `.archives/`); `--dry-run` does.
- **FSTRIM on Windows** is significantly slower without the VirtIO `discard_granularity` XML fix — see [Known Issues](#known-issues--mitigations). VMs without a QEMU guest agent are skipped automatically; the exclude file is for VMs that *have* an agent but should still be excluded (e.g., database servers where TRIM causes latency spikes, legacy guests with buggy drivers).
- **Each config instance needs its own `BACKUP_PATH`.** To keep several instances' backups in one location, such as `/mnt/backup`, give each instance its own folder under it: `/mnt/backup/prod/` for one and `/mnt/backup/dev/` for another. The directory structure is `$BACKUP_PATH/<vm_name>/<period>/`, where `<period>` depends on the rotation policy (`YYYYMMDD` daily, `YYYY-Www` weekly, `YYYYMM` monthly; `accumulate` has no period subdirectory). See [Period ID Generation](#period-id-generation). Instances that do share one `BACKUP_PATH` also share its backup catalogue, and retention then goes wrong in ways listed under [Known Issues](#known-issues--mitigations). For one, a chain stranded by a change away from `accumulate` is never reclaimed for a VM another instance has also backed up: it is kept, and reported each time retention runs for the VM (see [Stranded `accumulate` chains](#stranded-accumulate-chains)). The same holds after an instance is renamed while keeping its `BACKUP_PATH`.

#### vm_overrides.conf — Per-VM Policies

Override the default rotation policy for specific VMs. Format is a bash associative array:

```bash
declare -gA VM_POLICY
VM_POLICY["critical-db"]="accumulate"     # Former-policy backups may be auto-removed; archived chains too if ACCUMULATE_RETAIN_POINTS is set
VM_POLICY["template-win11"]="never"       # Not backed up; its backups may still be auto-removed
```

See the [rotation policy options](#rotation-policies) above for available values. A non-empty value that is not one of the five is not obeyed: for a VM that no exclusion pattern matches, the VM is still backed up, under the hard-coded safe default `accumulate`, the mistake is reported by name once per run, and no retention tier removes that VM's backups until the value is corrected. See [Unrecognised rotation policy values](#unrecognised-rotation-policy-values).

#### exclude_patterns.conf — Pattern-Based Exclusions

Exclude VMs by name using glob patterns. Format: `EXCLUDE_PATTERNS+=("pattern")`. An excluded VM is treated as rotation policy `never`: it is not backed up, and the backups it already has are deleted once they are `RETENTION_ORPHAN_MAX_AGE_DAYS` (default 90) days old, the last one included (see [Tier 2](#tier-2-orphaned-policy-retention-age-based)).

```bash
EXCLUDE_PATTERNS+=("test-*")       # Exclude test VMs
EXCLUDE_PATTERNS+=("*-template")   # Exclude templates
```

#### fstrim_exclude.conf — FSTRIM Exclusions

One glob pattern per line. `#` comments and blank lines ignored. VMs matching any pattern are silently skipped (logged as `"excluded"`). Useful for database servers (TRIM latency spikes), legacy guests with buggy VirtIO drivers, or VMs with known guest agent issues. VMs without an agent are skipped automatically — this file is for VMs that *have* an agent but should be excluded.

#### email.conf — Notifications

| Setting | Default | Description |
|---------|---------|-------------|
| `EMAIL_ENABLED` | `no` | Master switch (disabled by default; set to `yes` to enable) |
| `EMAIL_RECIPIENT` | *(required)* | Destination address |
| `EMAIL_SENDER` | *(required)* | From address |
| `EMAIL_HOSTNAME` | system hostname | Host name shown in the report body, and in the subject of a `--replicate-only` or `--prune` report |
| `EMAIL_SUBJECT_PREFIX` | `[VM Backup]` | Subject line prefix |
| `EMAIL_ON_SUCCESS` | `yes` | Send on successful backup |
| `EMAIL_ON_FAILURE` | `yes` | Send when the run failed (VMs failed and none was backed up, or a `--replicate-only` or `--prune` run failed), and for a run that did not finish (stopped, interrupted, or ended early with an error). A partial run (some VMs backed up, some failed) is sent whatever this and `EMAIL_ON_SUCCESS` say |

A local copy or cloud upload that fails or is cancelled does not by itself make a backup run a failure: with no VM failure the run is a success, so under `EMAIL_ON_SUCCESS="no"` (for Slack, `SLACK_ON_SUCCESS="no"`) it sends no report. The log and `sudo vmbackup --status --replication` show the upload's result. A `--replicate-only` run whose upload fails ends as failed, and `EMAIL_ON_FAILURE` / `SLACK_ON_FAILURE` govern its report.

Replication summaries and the (future) disk-usage section are rendered automatically when their underlying data is present — there is no per-section toggle.

#### slack.conf — Slack Notifications

| Setting | Default | Description |
|---------|---------|-------------|
| `SLACK_ENABLED` | `no` | Master switch (disabled by default; set to `yes` to enable) |
| `SLACK_WEBHOOK_URL` | *(required)* | Slack incoming-webhook URL (`https://hooks.slack.com/services/...`) |
| `SLACK_HOSTNAME` | short hostname | Hostname shown in the message title |
| `SLACK_TITLE_PREFIX` | `[vmbackup]` | Title prefix |
| `SLACK_ON_SUCCESS` | `yes` | Post on successful sessions |
| `SLACK_ON_FAILURE` | `yes` | Post on failed / partial sessions, and for a run that did not finish (stopped, interrupted, or ended early with an error) |
| `SLACK_TIMEOUT` | `10` | `curl --max-time` for the webhook POST (seconds) |

Independent of email — both can be enabled at the same time. Needs only `curl` (install it if not present — the package does not pull it in). See [Slack Notifications](#slack-notifications) for the full behaviour.

#### replication_local.conf — Local/NAS Destinations

Global settings apply to all destinations. Per-destination settings use a numbered `DEST_N_` prefix.

| Setting | Default | Description |
|---------|---------|-------------|
| `REPLICATION_ENABLED` | `no` | Master switch |
| `REPLICATION_ON_FAILURE` | `continue` | `continue` / `abort` |
| `REPLICATION_SPACE_CHECK` | `skip` | `skip` / `warn` / `disabled` |
| `REPLICATION_MIN_FREE_PERCENT` | `10` | Minimum free space % for warn mode |

Per-destination (replace `N` with `1`, `2`, etc.):

| Setting | Example | Description |
|---------|---------|-------------|
| `DEST_N_ENABLED` | `no` | Enable this destination |
| `DEST_N_NAME` | `local-backup` | Human-readable label |
| `DEST_N_TRANSPORT` | `local` | Transport driver: `local`, `ssh`, `smb` (NFS destinations use `local` against the mounted path; `ssh`/`smb` are unimplemented scaffolds — see [Transport Drivers](#transport-drivers-transportssh)) |
| `DEST_N_PATH` | `/mnt/backups` | Destination path (or `HOST:PATH` for ssh) |
| `DEST_N_SYNC_MODE` | `mirror` | `mirror` (--delete) / `accumulate` |
| `DEST_N_BWLIMIT` | `0` | KB/s bandwidth limit (0=unlimited) |
| `DEST_N_VERIFY` | `size` | `none` / `size` / `checksum` |

SSH destinations additionally require `DEST_N_HOST`, `DEST_N_USER`, `DEST_N_PORT`, and `DEST_N_SSH_KEY`.

Give each local destination its own `DEST_N_NAME`: local replication keeps each destination's status and transport by its name, so when two destinations share one, only the later-numbered one's are recorded.

#### replication_cloud.conf — Cloud Destinations

Global settings apply to all cloud destinations. Per-destination settings use a numbered `CLOUD_DEST_N_` prefix.

| Setting | Default | Description |
|---------|---------|-------------|
| `CLOUD_REPLICATION_ENABLED` | `no` | Master switch |
| `CLOUD_REPLICATION_SCOPE` | `everything` | `everything` / `archives-only`. Any other value (`monthly` included) fails that destination on every run. |
| `CLOUD_REPLICATION_SYNC_MODE` | `mirror` | `mirror` / `accumulate-all`. `accumulate-valid` is accepted but uploads nothing in this release: it sends only `.zst`, `.gz` or `.lz4` files lying directly in a `.archives/` folder, which vmbackup never writes, so the destination is recorded as skipped on every run, and a run in which no VM failed is reported `INCOMPLETE`. |
| `CLOUD_REPLICATION_POST_VERIFY` | `checksum` | `none` / `size` / `checksum` |
| `CLOUD_REPLICATION_ON_FAILURE` | `continue` | `continue` / `abort` |
| `CLOUD_REPLICATION_DEFAULT_BWLIMIT` | `0` | KB/s (0=unlimited) |
| `CLOUD_REPLICATION_EXPIRY_WARN_DAYS` | `30` | Token expiry warning threshold |
| `CLOUD_REPLICATION_EXPIRY_CRITICAL_DAYS` | `7` | Token expiry critical threshold |
| `CLOUD_REPLICATION_LOG_LEVEL` | *(inherits)* | Override main `LOG_LEVEL` for cloud verbosity |
| `CLOUD_REPLICATION_USE_LOCKFILE` | `yes` | Concurrent replication lock |
| `CLOUD_REPLICATION_LOCK_TIMEOUT` | `3600` | Seconds before stale lock is broken |
| `CLOUD_REPLICATION_VM_EXCLUDE` | *(empty)* | Comma-separated VM names to skip |
| `CLOUD_REPLICATION_DRY_RUN` | `no` | Preview mode |

Per-destination (replace `N` with `1`, `2`, etc.):

| Setting | Example | Description |
|---------|---------|-------------|
| `CLOUD_DEST_N_ENABLED` | `no` | Enable this destination |
| `CLOUD_DEST_N_NAME` | `sharepoint-backup` | Human-readable label |
| `CLOUD_DEST_N_PROVIDER` | `sharepoint` | Provider type |
| `CLOUD_DEST_N_REMOTE` | `sharepoint:` | rclone remote name |
| `CLOUD_DEST_N_PATH` | `VMBackups` | Folder within the remote |
| `CLOUD_DEST_N_SCOPE` | *(global)* | Per-dest scope override |
| `CLOUD_DEST_N_SYNC_MODE` | *(global)* | Per-dest sync mode override |
| `CLOUD_DEST_N_BWLIMIT` | `0` | Per-dest bandwidth limit |
| `CLOUD_DEST_N_VERIFY` | *(global)* | Per-dest verify override |
| `CLOUD_DEST_N_MAX_SIZE` | `250G` | Provider file size limit (e.g. SharePoint) |
| `CLOUD_DEST_N_SECRET_EXPIRY` | *(empty)* | Credential expiry date (`YYYY-MM-DD`) |

### Cloud Authentication (SharePoint)

SharePoint requires **delegated authentication** (device code flow) for uploads longer than 1 hour.

**Why Delegated Auth?**
- Client credentials have a **1-hour hard token limit** with no refresh
- Uploads >1 hour fail with `401 Unauthorized`
- Delegated auth provides automatic token refresh via 90-day refresh token

#### Step-by-Step: Setting Up SharePoint Cloud Replication

Follow these steps **in order** when deploying vmbackup to a new host or enabling cloud replication for the first time.

##### Step 1: Install rclone

```bash
sudo apt install rclone
```

Verify it's installed:
```bash
rclone version
```

##### Step 2: Edit replication_cloud.conf

Open the cloud replication config for your config instance (e.g., `default`):

```bash
sudo nano /opt/vmbackup/config/default/replication_cloud.conf
```

Set these values:

```bash
# Enable cloud replication
CLOUD_REPLICATION_ENABLED="yes"

# Configure destination
CLOUD_DEST_1_ENABLED="yes"
CLOUD_DEST_1_NAME="sharepoint-backup"
CLOUD_DEST_1_PROVIDER="sharepoint"
CLOUD_DEST_1_REMOTE="sharepoint:"         # rclone remote name (must match step 3)
CLOUD_DEST_1_PATH="VMBackups"             # folder name in SharePoint doc library
```

Save and close. The folder name in `CLOUD_DEST_1_PATH` will be created automatically on the first upload if it doesn't exist.

##### Step 3: Run sharepoint_auth.sh

This interactive script configures the rclone remote and authenticates with SharePoint:

```bash
sudo /opt/vmbackup/cloud_transports/sharepoint_auth.sh --instance default
```

The script will:
1. Read `CLOUD_DEST_1_REMOTE` and `CLOUD_DEST_1_PATH` from your config (step 2)
2. Launch `rclone config` interactively — follow the prompts:

   | Prompt | Answer |
   |--------|--------|
   | Storage type | `onedrive` |
   | Client ID | Leave blank (press Enter) |
   | Client secret | Leave blank (press Enter) |
   | Region | `global` |
   | Use web browser to authenticate | `n` (device code flow) |

3. **Device code flow:** The script displays a URL and a code. Open the URL in any browser (even on your phone), sign in with your Microsoft 365 account, and enter the code.

4. After authentication succeeds:

   | Prompt | Answer |
   |--------|--------|
   | Drive type | `sharepoint` |
   | Site URL | Your SharePoint site URL (e.g., `https://contoso.sharepoint.com/sites/backups`) |
   | Document library | Select from the listed libraries |

5. The script verifies the connection and checks for the destination folder.

##### Step 4: Verify the connection

```bash
sudo /opt/vmbackup/cloud_transports/sharepoint_auth.sh --test-only
```

You should see the remote listing and available space. If this works, cloud replication is ready.

##### Step 5: Run a backup to test

```bash
sudo vmbackup --run --config-instance default --dry-run
```

Check the output for cloud replication steps. Remove `--dry-run` to run for real.

##### Troubleshooting

| Symptom | Cause | Fix |
|---------|-------|-----|
| `401 Unauthorized` during upload | Token expired | Run `sharepoint_auth.sh --instance default` |
| `Failed to get token` | Server idle 90+ days, refresh token expired | Run `sharepoint_auth.sh --instance default` |
| Wrong folder | `CLOUD_DEST_1_PATH` doesn't match | Edit `replication_cloud.conf`, no re-auth needed |
| Wrong SharePoint site | Site URL baked into rclone config | Run `sharepoint_auth.sh` to reconfigure |

#### Three-Layer Configurability Model

SharePoint cloud replication has three independently configurable layers:

| Layer | What it controls | Where configured | When set |
|-------|-----------------|------------------|----------|
| **SharePoint Site URL** | Which SharePoint site to connect to | `rclone config` (interactive) | During initial setup or re-auth |
| **Document Library** | Which document library within the site | `rclone config` (stored as `drive_id`) | During initial setup or re-auth |
| **Folder** | Folder within the document library | `CLOUD_DEST_N_PATH` in `replication_cloud.conf` | Any time via config edit |

**Example mapping:**
```
rclone remote "sharepoint:" → https://contoso.sharepoint.com/sites/backups
                              └── Document Library: "Shared Documents" (drive_id in rclone.conf)
                                  └── Folder: "VMBackups" (CLOUD_DEST_1_PATH in vmbackup config)
```

#### sharepoint_auth.sh

Interactive helper script for configuring or re-authenticating rclone with any SharePoint site. Supports multiple vmbackup config instances, auto-discovers settings, and works on headless servers via device code flow.

**Usage:**
```bash
# Auto-discover instances and choose interactively
sudo ./cloud_transports/sharepoint_auth.sh

# Use settings from a specific vmbackup config instance
sudo ./cloud_transports/sharepoint_auth.sh --instance dev

# Specify remote name and folder directly
sudo ./cloud_transports/sharepoint_auth.sh --remote sharepoint --folder VMBackups

# Test existing connection without re-authenticating
sudo ./cloud_transports/sharepoint_auth.sh --test-only

# Use a specific rclone config file
sudo ./cloud_transports/sharepoint_auth.sh --config /path/to/rclone.conf
```

**Options:**

| Option | Default | Description |
|--------|---------|-------------|
| `--remote NAME` | `sharepoint` | rclone remote name |
| `--folder PATH` | from config instance | Folder in document library to verify/create |
| `--instance NAME` | auto-detect | vmbackup config instance (e.g., `dev`, `default`) |
| `--config FILE` | `/root/.config/rclone/rclone.conf` | rclone config file path |
| `--test-only` | — | Test existing connection, don't re-authenticate |

**Instance auto-discovery:** When run without `--folder` or `--instance`, the script scans `config/*/replication_cloud.conf` and presents a menu showing each instance's `CLOUD_DEST_1_REMOTE` and `CLOUD_DEST_1_PATH`.

**Interactive rclone config flow:**
During the `rclone config` step, you will choose:
1. **Storage type:** `onedrive` (Microsoft OneDrive)
2. **Client ID/secret:** Leave blank (uses rclone's default Microsoft app)
3. **Region:** `global` (unless in a special region)
4. **Web browser auth:** `n` (triggers device code flow — works on headless servers)
5. **Drive type:** `sharepoint` (SharePoint site documentLibrary)
6. **Site URL:** Your SharePoint site URL (e.g., `https://contoso.sharepoint.com/sites/backups`)
7. **Document Library:** Select from the listed libraries (stored as `drive_id`)

**Token Lifecycle:**

```mermaid
flowchart TD
    A["Initial Setup<br/>(one-time)"] --> B["Normal Operation<br/>(automatic)"]
    B --> C{"Access token<br/>expires (1hr)"}
    C --> D["rclone uses<br/>refresh token"]
    D --> E["New access token<br/>issued"]
    E --> C
    B --> F{"Idle 90+ days?"}
    F -->|No| C
    F -->|Yes| G["Re-auth needed<br/>Run sharepoint_auth.sh"]
    G --> A
```

**When to re-run:**
- Initial setup (first time on a new host)
- After 90+ days of inactivity (refresh token expired)
- `401 Unauthorized` or token expired errors
- Changing to a different SharePoint site or document library

**rclone Config Location:** `/root/.config/rclone/rclone.conf`

> **Note:** The rclone config is global (per-host, under root), not per-instance.
> Multiple vmbackup instances on the same host share the same rclone remote but
> differentiate by `CLOUD_DEST_N_PATH` (folder) in each instance's config.

### Unified Logging System

All modules share a unified logging system with configurable verbosity levels.

#### Log Level Hierarchy

| Level | Numeric | Description |
|-------|---------|-------------|
| `ERROR` | 3 | Errors only (quietest) |
| `WARN` | 2 | Errors + warnings |
| `INFO` | 1 | Normal operation (default) |
| `DEBUG` | 0 | Verbose debugging |

**Important:** All messages are *always* written to the log file regardless of level. The `LOG_LEVEL` setting controls which messages appear on screen (stderr).

#### Configuration

Set in `vmbackup.conf` per instance:

```bash
# config/default/vmbackup.conf - Production (quiet)
LOG_LEVEL="INFO"

# config/test/vmbackup.conf - Testing (verbose)
LOG_LEVEL="DEBUG"
```

#### Inheritance Model

All modules inherit `LOG_LEVEL` from `vmbackup.conf`:

- **vmbackup.sh**: Uses `LOG_LEVEL` directly
- **replication_cloud_module.sh**: Inherits `LOG_LEVEL` unless `CLOUD_REPLICATION_LOG_LEVEL` is explicitly set
- **Transport drivers**: Delegate to main `log_*()` functions, automatically respect `LOG_LEVEL`

#### Cloud Module Override

For cloud-specific verbosity (e.g., debugging SharePoint issues while keeping main logs quiet):

```bash
# config/*/replication_cloud.conf
# Uncomment only if you need cloud-specific verbosity different from main LOG_LEVEL
CLOUD_REPLICATION_LOG_LEVEL="debug"  # Override: debug|info|warn|error
```

#### Log Format

All log messages follow a consistent format:

```
[timestamp] [LEVEL] [module.sh] [function] message
```

Example output:
```
[2026-02-03 14:30:15 AEDT] [INFO] [vmbackup.sh] [perform_backup] Starting backup for win11-pro
[2026-02-03 14:30:16 AEDT] [DEBUG] [replication_cloud_module.sh] [replicate_to_cloud] Using transport: sharepoint
[2026-02-03 14:30:17 AEDT] [INFO] [cloud_transport_sharepoint.sh] [upload_files] Uploading 3 files to SharePoint
```

#### Recommended Settings by Environment

| Instance | `LOG_LEVEL` | Use Case |
|----------|-------------|----------|
| `default` | `INFO` | Production - clean output |
| `test` | `DEBUG` | Development - full verbosity |
| `template` | `INFO` | Documentation reference |

---

## VM State Handling

### State Detection Flow

`virsh domstate` determines the VM's power state. The backup method and type follow from the state and agent availability:

| VM State | Condition | Method | Backup Type |
|----------|-----------|--------|-------------|
| Running | QEMU agent available | FSFREEZE + backup | auto or full |
| Running | No QEMU agent | Pause VM + backup | auto or full |
| Shut off | Disk changed since last backup | — | copy |
| Shut off | Disk unchanged | — | Skip |
| Paused | — | Treated as running | auto or full |

### Running VMs (Online)

**With QEMU Guest Agent:**
- Uses `virsh qemu-agent-command` to verify agent responsiveness
- Enables FSFREEZE for application-consistent snapshots
- Backup type: `auto` (incremental) or `full` (boundary)

**Without QEMU Guest Agent:**
- VM is **paused** during backup to ensure crash-consistent snapshot
- Pause state monitored to ensure resume after backup completes
- Backup type: `auto` or `full`

### Shut Off VMs (Offline)

**Disk Change Detection:**
```
Compares disk mtime against last backup timestamp
├── mtime > last_backup → Disk changed → ARCHIVE + COPY backup
└── mtime ≤ last_backup → Unchanged → SKIP backup
```

**Key Behaviors:**
- Clean shutdown **always** modifies disk (mtime updates)
- First offline day after running = archive chain + copy backup
- Subsequent offline days with no changes = skip backup
- Copy backup preserved, not chain

### Paused VMs

Treated identically to running VMs. The script's pause/resume logic handles backup coordination.

---

## Backup Types & Strategies

### Backup Type Decision Matrix

| Condition | Backup Type | Backup level (`-l`) |
|-----------|-------------|---------------------|
| New period of the VM's own rotation policy (day, ISO week or month; see [Period ID Generation](#period-id-generation)) | `full` | `virtnbdbackup -l full` |
| Day 01 AND no existing valid data | `full` | `virtnbdbackup -l full` |
| Day 01 AND existing valid chain | `auto` | `virtnbdbackup -l auto` |
| Recovery flag present | `full` | `virtnbdbackup -l full` |
| Offline VM with changes | `copy` | `virtnbdbackup -l copy` |
| First backup ever | `full` | `virtnbdbackup -l full` |
| Normal daily backup | `auto` | `virtnbdbackup -l auto` |

### Retry Strategy

```mermaid
flowchart TD
    A["Backup Attempt"] --> B{"Result?"}
    B -->|Success| C["Complete"]
    B -->|Failure| D{"Backup type?"}
    D -->|AUTO| E["Convert to FULL<br/>Retry"]
    E --> A
    D -->|FULL| F{"Retries left?"}
    F -->|Yes| G["Archive chain<br/>Re-validate<br/>Wait"] --> A
    F -->|No| H["Failed"]
```

---

## Checkpoint System

### Checkpoint Storage Locations

| Location | Purpose | Created By |
|----------|---------|------------|
| `/var/lib/libvirt/qemu/checkpoint/<vm>/` | Primary libvirt checkpoint metadata | `virsh checkpoint-create` |
| `<backup_dir>/checkpoints/` | Backup-local checkpoint copy | `virtnbdbackup` |
| `<backup_dir>/<vm>.cpt` | JSON array of checkpoint names | `virtnbdbackup` |
| QEMU qcow2 bitmaps | Dirty block tracking inside disk | QEMU/libvirt |

### Checkpoint Chain Lifecycle

The first backup creates a full image (`vda.full.data`), the initial checkpoint (`checkpoint.0`), and the checkpoint list (`vm.cpt`). Subsequent backups append incrementals (`vda.inc.*.data`) and new checkpoints, growing the chain. At the period boundary the entire chain is archived, all checkpoints are cleared, and a fresh full backup starts the next chain.

### Validation States

The `validate_backup_state()` function performs 5-phase validation:

| State | Meaning | Action |
|-------|---------|--------|
| `clean` | No issues detected | Proceed with backup |
| `copy_backup` | Valid offline copy backup exists | Archive copy → FULL backup |
| `stale_metadata` | Backup data and the chain's metadata are in the folder, but QEMU holds no checkpoints, or the folder's `.cpt` checkpoint list is missing or invalid | Archive chain (when it holds a full or copy backup) → clean metadata → FULL |
| `fresh_start` | Deliberate start of a new chain: QEMU still holds the checkpoints of the chain the VM has left, and the folder holds no chain (see [Configuration Options for Recovery](#configuration-options-for-recovery)) | Clear those checkpoints → FULL |
| `broken_chain` | Checkpoint/bitmap mismatch | Archive chain → FULL |
| `missing_backup_data` | Chain metadata (`checkpoints/` files, a `.cpt` list or other chain markers) in the folder, but no `.data` files | FULL backup |
| `incomplete_backup` | Partial `.partial` files | Clean partial → FULL |

---

## Rotation Policies

### Period ID Generation

Each rotation policy uses a period format that determines the backup directory name and when chains are archived:

| Policy | Period Format | Period Boundary | Example ID |
|--------|---------------|-----------------|------------|
| `daily` | `YYYYMMDD` | New day | `20260206` |
| `weekly` | `YYYY-Www` (ISO) | Monday | `2026-W06` |
| `monthly` | `YYYYMM` | 1st of month | `202602` |
| `accumulate` | None | None (chain grows until `ACCUMULATE_HARD_LIMIT` archives it) | N/A |

The `get_period_id()` function generates these identifiers:

```bash
get_period_id "daily" "2026-02-06"   →  "20260206"
get_period_id "weekly" "2026-02-06"  →  "2026-W06"
get_period_id "monthly" "2026-02-06" →  "202602"
get_period_id "monthly" "2026-03-01" →  "202603"  # ← PERIOD BOUNDARY
```

When the current date crosses a period boundary of a VM's own rotation policy (see below), that VM's active chain is archived and a new full backup starts. Retention settings (`RETENTION_DAYS`, `RETENTION_WEEKS`, `RETENTION_MONTHS`) control how many period folders are kept. An `accumulate` VM makes no period folders of its own: its archived chains, in `<vm>/.archives/`, are kept indefinitely unless `ACCUMULATE_RETAIN_POINTS` is set, which caps them (see [Accumulate Archive Retention](#accumulate-archive-retention)). Switching a VM away from `accumulate` moves nothing: its flat chain and `<vm>/.archives/` stay where they are, and Tier 2 reclaims them `RETENTION_ORPHAN_MAX_AGE_DAYS` after the change, or keeps and reports them when the backup catalogue cannot establish the change (see [Stranded `accumulate` chains](#stranded-accumulate-chains)). Once an `accumulate` VM is deleted or renamed in libvirt, its directory is counted down and what vmbackup wrote in it, flat chain and `<vm>/.archives/` included, is reclaimed (see [Backup Directories Whose VM Is Not in libvirt](#backup-directories-whose-vm-is-not-in-libvirt)). See [Rotation Policies](#rotation-policies) and [Tier 2: Orphaned Policy Retention](#tier-2-orphaned-policy-retention-age-based) for details.

**Whose period boundary.** A VM's own rotation policy sets when its chain restarts: its entry in vm_overrides.conf if it has one, otherwise `DEFAULT_ROTATION_POLICY`. A boundary of the default policy does not restart the chain of a VM that has its own policy. Under a `weekly` default, a `monthly` VM starts a new chain on the 1st of the month, not every Monday; under the shipped `monthly` default, a `weekly` VM starts one each Monday, with no extra full backup on the 1st; and an `accumulate` VM is not restarted by the calendar at all: its chain grows until `ACCUMULATE_HARD_LIMIT` archives it. An entry whose value vmbackup does not recognise counts as a policy of the VM's own too: the VM is backed up under `accumulate` (see [Unrecognised rotation policy values](#unrecognised-rotation-policy-values)), so the calendar does not restart its chain either.

**Upgrading with a VM whose chain was restarted too often.** Before 0.6.3 the chain of a VM with its own policy was also restarted whenever the default policy's period rolled over, and each such restart archived the VM's chain inside its current folder. After the upgrade such a VM carries on with incremental backups in its current folder until its own period next rolls over (an `accumulate` VM, until its chain reaches `ACCUMULATE_HARD_LIMIT`); the upgrade itself does not start a new chain. On the first such backup the run logs an INFO line beginning `VM policy override (<policy>):` and writes the VM's own period into the folder's `.full-backup-month` marker; a `--dry-run` only logs. The extra archived chains stay where they are and remain restorable until retention removes them: for a `daily`, `weekly` or `monthly` VM they lie in `<period>/.archives/` and go with their period folder, under the retention settings above; for an `accumulate` VM they lie in `<vm>/.archives/`, where the existing `ACCUMULATE_RETAIN_POINTS` rule applies, so they are kept unless that cap is set (see [Accumulate Archive Retention](#accumulate-archive-retention)).

---

## Archive Chain Management

This section provides exhaustive documentation of how backup chains are created, archived, and managed over time, including the effects of policy changes.

### Archive Structure

```
<backup_dir>/.archives/
├── chain-2026-01-14/           # Archived chain from Jan 14
│   ├── checkpoints/
│   │   ├── virtnbdbackup.0.xml
│   │   ├── virtnbdbackup.1.xml
│   │   └── virtnbdbackup.2.xml
│   ├── vda.full.data
│   ├── vda.inc.virtnbdbackup.1.data
│   ├── vda.inc.virtnbdbackup.2.data
│   └── vm.cpt
├── chain-2026-01-14.1/         # Collision handling (same day)
└── chain-2026-01-17/           # Another archived chain
```

### Archive Naming Convention

```
.archives/chain-YYYY-MM-DD[.N]/
```
- Date is when the archive was **created** (not when chain started)
- `.N` suffix disambiguates multiple archives created on the same day across **separate** invocations (collision handling)

#### In-Session Re-Entry Guard (0.6.0)

Within a single `vmbackup` invocation, the same VM can never be archived twice. Before 0.6.0 a code path that re-entered the archival routine for an already-archived VM in the same run produced a spurious collision-suffixed directory (`.archives/chain-<date>.1`) holding a duplicate of the chain just moved. A per-VM in-session guard now short-circuits the second attempt, so a `.N` suffix only ever results from genuinely separate invocations landing on the same calendar day — never from a single run archiving one VM twice.

### Files Moved During Archive

| File Pattern | Description | Archived? |
|-------------|-------------|-----------|
| `*.full.data` / `*.copy.data` | Full / offline-copy backup data | Yes — moved |
| `*.data.chksum` | Backup data checksums | Yes — moved |
| `*.inc.virtnbdbackup.*.data` | Incremental data | Yes — moved |
| `*.cpt` | Checkpoint name list | Yes — moved |
| `*.qcow.json` | QCOW metadata | Yes — moved |
| `vmconfig.virtnbdbackup.*.xml` | VM config snapshots | Yes — moved |
| `virtnbdbackup.*.xml` | Backup metadata | Yes — moved |
| `checkpoints/` | Checkpoint XML directory | Yes — moved whole |
| `config/` | VM libvirt XML snapshots | Yes — moved whole |
| `tpm-state/` | TPM state (incl. BitLocker keys) | Yes — moved whole |
| `*_VARS.fd` / `OVMF_CODE*.fd` | NVRAM / firmware images | Yes — moved |
| `.tpm-backup-marker` | TPM capability marker | Copied — the original stays in the period so the next chain's first backup detects TPM capability |

### Archive Triggers

| Trigger | Condition | Action |
|---------|-----------|--------|
| Period boundary | New period (day/week/month) of the VM's own rotation policy: its vm_overrides.conf entry if it has one, otherwise `DEFAULT_ROTATION_POLICY`. A boundary of the default policy does not restart the chain of a VM that has its own policy (see [Period ID Generation](#period-id-generation)) | Archive current chain, start FULL |
| Accumulate hard limit | An `accumulate` VM's live chain holds `ACCUMULATE_HARD_LIMIT` restore points or more (default 365; the full or copy backup counts one, each incremental level one more), checked before the VM is backed up or skipped | Archive chain to `<vm>/.archives/`, clear the VM's QEMU checkpoints, start FULL |
| Policy change | Rotation policy differs from last backup | Start FULL in the new policy's folder (no backup for `never`); the old chain is normally not archived. A change between `daily`, `weekly` and `monthly` archives only chain files already lying in the new policy's period folder, normally none because that folder is new: the old chain stays as it is in its old period folder, for [Tier 2](#tier-2-orphaned-policy-retention-age-based)'s orphan sweep. A change away from `accumulate` archives none of its chain: the flat chain and `<vm>/.archives/` stay in the VM folder, for the [stranded-chain reclaim](#stranded-accumulate-chains), and for `daily`, `weekly` or `monthly` the FULL starts in the new policy's period folder. A change to `accumulate` archives only chain files already lying directly in the VM folder, normally none: the old period folders stay, for [Tier 2](#tier-2-orphaned-policy-retention-age-based)'s orphan sweep, also when the VM is shut off and its backup goes ahead: the clearing of the VM folder before that fresh full leaves period folders in place. A change to `never` archives nothing: the VM is excluded, and the change is recorded in `config_events`; a VM newly matched by an `EXCLUDE_PATTERNS` entry resolves to `never` and is excluded and recorded the same way |
| Offline VM changes | Disk modified since last backup | Archive chain → Copy backup |
| Running VM full reset | Orphaned data detected | Archive before overwrite |
| Online transition | VM started, copy backup exists | Archive copy → Fresh FULL |

### Archive Size Calculation

```
Chain with N incrementals:
  Archive Size ≈ Full_Size + (N × Avg_Incremental_Size)
  
Example (27 restore points):
  11.4 GiB (full) + 26 × 250 MB = 11.4 + 6.5 = ~18 GiB
```

### Accumulate Archive Retention

An `accumulate` VM's live chain sits directly under `<vm>/`. Each time that chain reaches `ACCUMULATE_HARD_LIMIT` restore points, or another archive trigger fires, the chain is moved whole into `<vm>/.archives/chain-<date>[.N]/` and a fresh full backup starts. `ACCUMULATE_HARD_LIMIT` governs only the live chain's length; it never capped how many archived chains are kept, so without a cap an `accumulate` VM's archived history grows for as long as the VM exists. `ACCUMULATE_RETAIN_POINTS` is that cap.

**What it caps.** The restore points an `accumulate` VM keeps in total: its live chain plus every archived chain under `<vm>/.archives/`, each directory counted the way `ACCUMULATE_HARD_LIMIT` counts the live chain — one for a full or copy backup, plus one per distinct incremental level, with disks not multiplied. When the total exceeds the cap, retention removes whole archived chains, oldest first by the catalogue's record of when each was archived (a directory name is a label, not proof of age), until the total is at or under the cap. The live chain is never removed, and neither is anything in `.archives/` that is not a `chain-*` directory. A chain goes whole or not at all, so the cap is a ceiling, not an exact figure: the total lands at or under it, possibly well under — or stays above it when the live chain alone exceeds it, or when one of the holds below stops removal. The setting applies to the whole config instance: one value for every `accumulate` VM of that instance.

**Unset is unlimited.** Unset or empty — the shipped default — the cap reads, logs and writes nothing, exactly the behaviour before the setting existed, so an upgrade changes no archived chain until you set it. **Recommended:** set it on any install with `accumulate` VMs, because without it their archived chains keep growing. To size it: with one backup a day, the cap is roughly the days of history kept; a chain archived at `ACCUMULATE_HARD_LIMIT` normally holds that many restore points, so a multiple of that value matches whole chains — with `ACCUMULATE_HARD_LIMIT=7` and daily backups, a cap of `56` keeps about eight weeks. Before the first real run with it set, preview it with `sudo vmbackup --run --dry-run` (see the dry run below).

**What does not change.** `ACCUMULATE_HARD_LIMIT` and `ACCUMULATE_WARN_DEPTH` keep their meaning, default and effect, and neither enters the cap's decision. The value must be a whole number of at least 1, without sign, spaces or leading zeros. `0`, a negative, a non-number, a leading zero or a value with spaces is not a valid cap and is not read as "keep nothing": each pass logs an ERROR naming the value and leaves every archived chain in place. (`0` is refused because in other settings, such as the bandwidth limits, it means unlimited.)

**What holds a chain back.** Retention walks the VM's archived chains oldest first while the total exceeds the cap, and each removal must pass these holds in turn. The first refusal stops removal for that VM on that pass; no newer chain is removed in its place.

| Hold | Rule | Logged; `retention_events` row |
|------|------|------|
| Path safety | The chain is a real directory (not a symbolic link) named `chain-*` directly under a `.archives/` that is not a symbolic link, passes `_is_safe_to_remove()`, and is on the same filesystem as `.archives/` | ERROR; `error`, `safety_check_failed` |
| Last full backup | When the live chain holds no `*.full.data` or `*.copy.data` file — for example just after a rotation whose backup was then skipped or failed — the newest archived chain holding one is kept, and the total may then stay above the cap | WARN; `skip`, `last_full` |
| Protection | The VM's `accumulate` `chain_health` row has `purge_eligible=0` (no vmbackup command sets this flag); a flag that cannot be read counts as protected | INFO (WARN when unreadable); `skip`, `protected` |
| Recordability | A chain is moved only while its removal can be recorded in the catalogue | ERROR |

Replication is not a hold: the cap removes a chain whether or not the catalogue records it as replicated (see [Retention and Replication](#retention-and-replication)). Anything the decision needs but cannot read — a directory's restore points, or the catalogue's record of archivings — keeps every archived chain of the VM for that pass, with a WARN.

**Chains vmbackup cannot date are kept.** A chain is dated when the latest archive event the catalogue holds for its exact path (in `chain_events`) is the `chain_archived` record its archiving wrote, and no removal leftover for that path is present (see below). A chain the catalogue does not record at its current path has no established age: one archived by hand or copied in, one archived before the catalogue recorded archivings, one recorded under a backup path the store has since moved from, or one re-created at a path whose last recorded event is its removal. While such a chain sits in a VM's `.archives/`, no chain of that VM is removed; each pass names it in a WARN and records a `skip` row, `order_unestablished`. A `chain-*` entry that is a symbolic link is never counted or removed, and neither is its target; each pass names it in an ERROR, removal stops at its place in the archiving order, and while the catalogue does not place it at all, no chain of that VM is removed. Remedy: move the entry out of `.archives/`, or remove it, once you have decided what it is.

**Removal leftovers.** A chain is first renamed whole to `.accum-removing.<N>.<chain name>` inside `.archives/`, then its removal is recorded, then it is deleted, so a chain never lies part-deleted at its `chain-*` path. If the deletion fails part-way, or the process dies after the rename, that hidden entry stays behind. It is never listed as a chain (vmrestore lists `chain-*` only), never counted or removed by retention, and named by an ERROR on every pass. Clear it by hand, according to whether its removal was recorded. It was if the catalogue's `chain_events` table holds a `chain_deleted` row for the VM at the chain's original path (its `chain_location` ends `/.archives/<chain name>`) recorded after that chain was archived; the INFO line `Removing archived chain: <path> (moved aside to <leftover>; …)`, logged once the removal is recorded, also shows it, as does an `rm_failed` row in `retention_events`. Remove such a leftover: it may be part-deleted, and renamed back it would be a chain whose latest event is its removal, which stays undated, so no chain of the VM is removed while it is there. Only a complete chain with no such `chain_deleted` row — the process stopped between the rename and the record — is renamed back to its `chain-*` name to restore it. While a leftover exists, a chain later archived at its original path stays undated, as above.

**The dry run.** `sudo vmbackup --run --dry-run` previews the cap for every `accumulate` VM and writes no catalogue row: for a VM the run skips, through the same pass a real run takes; for a VM whose backup it simulates, counting the restore point that backup would add. Each chain a real run would remove is named in a `[DRY RUN] Would remove archived chain` line, and each hold is logged as a real run would log it. Two limits apply:

1. On a night a real run archives the live chain before taking a new full — the pre-backup rotation at `ACCUMULATE_HARD_LIMIT`, and the other paths that archive before a full — the preview still sees that chain as the live chain. With a cap below that chain's restore points plus one, the real run removes the chain it has just archived as well, and the preview does not name it.
2. For a damaged live chain holding no full backup, the preview can name chains the real run keeps under the last-full hold — never fewer.

The preview also stops short of the removal step itself, so it can name a chain whose removal a real run then refuses there, such as a chain that is itself a mount point (see [Mounts Inside an `accumulate` VM's Archives](#mounts-inside-an-accumulate-vms-archives)).

**Where the cap is enforced.** Wherever retention runs: after a successful backup, and for a VM the run skips. A session that aborts before its backup loop (the pre-flight free-space check, `DISK_ABORT_PCT` / `DISK_ABORT_GB`), a VM whose backup fails, and a VM skipped because another process holds its lock get no retention pass that night — as for every policy's retention. So setting the cap on a store already too full for a session to start frees no space until room is made some other way, or the abort threshold is lowered for one run.

**Restoring from an archived chain while the cap is set.** A restore that names the chain by path (`vmrestore --vm /path/to/<vm>/.archives/chain-<date>`) does not lock it against retention. Restore from an archived chain outside the backup window, or copy the chain aside first and restore from the copy.

**`--prune` is unchanged.** It does not apply the cap: it acts on period-nested archives and periods only. See [On-Demand Cleanup](#on-demand-cleanup---prune).

**When the VM stops being `accumulate`.** The cap applies only while a VM's configured policy is `accumulate`. Once the VM is switched to `daily`, `weekly`, `monthly` or `never`, the cap no longer runs for it, and its flat chain and `<vm>/.archives/`, every archived chain included, are reclaimed whole by Tier 2 once the change is `RETENTION_ORPHAN_MAX_AGE_DAYS` old, subject to that step's own checks (see [Stranded `accumulate` chains](#stranded-accumulate-chains)). A VM that is still `accumulate` is never touched by that step.

What each removal and refusal records in the catalogue is described under [Database Audit Trail](#accumulate-archive-retention-rows).

---

## Backup Lifecycle & Retention Management

### Overview

Backups move through a defined lifecycle from creation to eventual removal. The retention system is responsible for deciding *when* data is eligible for deletion, and the file management layer is responsible for *how* that deletion is executed, audited, and surfaced to operators.

```mermaid
flowchart LR
    create["Create<br/>Full or incremental<br/>backup"]
    active["Active<br/>Active chain in<br/>period directory"]
    archive["Archive<br/>Period rolls,<br/>chain archived<br/>to .archives/"]
    retain{"Retain / Delete<br/>Tier 1: Count<br/>Tier 2: Orphan<br/>Manual: CLI"}

    create --> active --> archive --> retain

    retain -->|soft-delete| mark["Soft-mark<br/>in DB (review)"]
    retain -->|automated| rm["rm -rf<br/>period directory"]
    mark -->|confirm| rm
    rm --> tombstone["Tombstone in<br/>chain_health<br/>+ audit logs"]
```

### Automated Retention System

Retention runs automatically for every VM whose rotation policy vmbackup recognises, in every session, not only after successful backups. The exception is a VM whose configured policy is not one of the five known policies and which no exclusion pattern matches: both tiers skip it, and no retention tier removes its backups until the value is corrected (see [Unrecognised rotation policy values](#unrecognised-rotation-policy-values)). Three entry points cover the full lifecycle:

```
post_backup_hook()                     (vmbackup_integration.sh)
  ├── run_retention_for_vm()           Tier 1: Active policy retention
  │   ├── get_vm_periods()             List period dirs matching current policy
  │   ├── count > retention_limit?     Count-based threshold
  │   ├── _remove_period()             Delete oldest excess periods
  │   └── (accumulate instead)         _accumulate_retain_points_pass():
  │                                    ACCUMULATE_RETAIN_POINTS archived-chain cap
  │
  └── run_orphan_retention_for_vm()    Tier 2: Orphaned policy retention
      ├── _stranded_accum_pass()       Flat chain + <vm>/.archives/ left by a
      │                                change away from accumulate (aged from
      │                                the change)
      ├── get_orphaned_periods()       Find dirs from previous rotation policies
      ├── calculate_orphan_age()       Age-based threshold (DB-backed)
      └── _remove_orphan_period()      Delete orphans at or past max age

run_retention_for_unbacked_vm()        (modules/retention_module.sh)
  Invoked from backup_vm()'s skip and exclude paths, and with trigger
  orphan_dir by the reclaim of a backup directory whose VM is not in
  libvirt, so that VMs which never reach post_backup_hook() still get
  retention enforced.
  ├── _remove_empty_period_dirs()      Stub cleanup (zero-data period dirs)
  ├── run_retention_for_vm()           Tier 1 (skipped only — excluded VMs
  │                                    short-circuit at policy=never)
  └── run_orphan_retention_for_vm()    Tier 2
```

The `trigger` argument propagates from each entry point through every helper into the `retention_events.triggered_by` audit column. Defined values: `post_backup`, `skipped`, `excluded`, `prune`, `orphan_retention`, `orphan_dir`; `orphan_dir` is written by the reclaim of [backup directories whose VM is not in libvirt](#backup-directories-whose-vm-is-not-in-libvirt), which a full session runs after its per-VM loop. The `action` column adds `remove_stub` for empty-period cleanup.

#### Tier 1: Active Policy Retention (Count-Based)

Removes the oldest period directories when the count exceeds the retention limit for the current rotation policy. For `accumulate`, which makes no period directories, it applies the `ACCUMULATE_RETAIN_POINTS` cap to the VM's archived chains instead.

| Policy | Retention Setting | Default | Effect |
|--------|-------------------|---------|--------|
| `daily` | `RETENTION_DAYS` | 7 | Keep 7 daily period folders |
| `weekly` | `RETENTION_WEEKS` | 4 | Keep 4 weekly period folders |
| `monthly` | `RETENTION_MONTHS` | 3 | Keep 3 monthly period folders |
| `accumulate` | `ACCUMULATE_RETAIN_POINTS` | unset (unlimited) | Caps restore points in total, live chain plus archived chains, by removing whole archived chains oldest first; unset, archived chains are kept indefinitely. The live chain's own length is limited separately by `ACCUMULATE_HARD_LIMIT`. See [Accumulate Archive Retention](#accumulate-archive-retention) |
| `never` | N/A | N/A | Excluded — no backups created |
| anything else | N/A | N/A | Not a known policy — this tier skips the VM entirely (see below) |

**Decision flow:** `count_vm_periods()` counts filesystem directories matching the current policy format → if count > limit → `head -n $excess` selects the oldest → `_remove_period()` on each.

A VM whose configured rotation policy is not one of the five known policies, and which no exclusion pattern matches, is skipped by this tier before any of that happens: no retention tier removes that VM's backups until the value is corrected. The VM is still backed up in the meantime, under the hard-coded safe default `accumulate`. See [Unrecognised rotation policy values](#unrecognised-rotation-policy-values).

#### Tier 2: Orphaned Policy Retention (Age-Based)

When a VM's rotation policy changes (e.g., weekly → monthly), old-format period directories become orphaned. Tier 2 uses age-based cleanup. Before its sweep of those directories it also reclaims the flat chain and `<vm>/.archives/` a change away from `accumulate` leaves behind (see [Stranded `accumulate` chains](#stranded-accumulate-chains) below). Its settings:

| Setting | Default | Purpose |
|---------|---------|---------|
| `RETENTION_ORPHAN_ENABLED` | `true` | Master switch, for period directories, stranded `accumulate` chains and backup directories whose VM is not in libvirt alike |
| `RETENTION_ORPHAN_MIN_AGE_DAYS` | 7 | Minimum age before deletion eligible. Plays no part for a backup directory whose VM is not in libvirt |
| `RETENTION_ORPHAN_MAX_AGE_DAYS` | 90 | Orphans this many days old or more are eligible for deletion; the policy change note below says how age is measured (a stranded `accumulate` chain is aged from the change instead). Plays no part for a backup directory whose VM is not in libvirt |
| `RETENTION_ORPHAN_DRY_RUN` | `false` | Preview mode, for period directories, stranded `accumulate` chains and backup directories whose VM is not in libvirt alike (their period folders and what vmbackup wrote at their top level), and for every VM: one the run backs up, skips or excludes. It does not stop the removal of empty period directories (no `*.data` file, no `.archives/`), count-based retention, or the `ACCUMULATE_RETAIN_POINTS` cap |
| `RETENTION_ORPHAN_DIR_GRACE_DAYS` | 7 | The countdown, in days, before a backup directory whose VM is not in libvirt is reclaimed: its period folders and what vmbackup itself wrote at its top level (see [below](#backup-directories-whose-vm-is-not-in-libvirt)) |

**Decision flow:** `get_orphaned_periods()` finds dirs not matching current policy format → `calculate_orphan_age()` queries DB for last successful backup age → age ≥ max_age → delete; min_age ≤ age < max_age → aging (kept); age < min_age → protected.

Wherever this tier would run, a VM whose configured rotation policy is not one of the five known policies, and which no exclusion pattern matches, is refused before the flow above is entered, so no orphan scan runs for it. (With `RETENTION_ORPHAN_ENABLED` false the tier does not run for any VM, so there is nothing to refuse and no scan either way.) That case is the one an unrecognised value is most dangerous in: every directory such a VM owns fails the "matches the current policy format" test, so without the exemption its whole live history would be classified as orphaned. Where the refusal does fire it is not a no-op — it is reported loudly, and outside a dry run it is recorded in the retention audit trail. No retention tier removes that VM's backups until the value is corrected. See [Unrecognised rotation policy values](#unrecognised-rotation-policy-values).

> **Policy change note:** When a VM's rotation policy changes (e.g., daily → weekly), old-format period directories become orphans automatically. Tier 2 ages each orphaned directory from the last successful backup the backup catalogue records for it, not from the policy change: one `RETENTION_ORPHAN_MAX_AGE_DAYS` days old or more by that measure is eligible for deletion and a younger one is kept, one the catalogue holds no successful backup for is aged from the date in its name (its period date), as a directory is when the catalogue, or its record of that directory's last successful backup, cannot be read, a catalogue that is present but unreadable included; a missing catalogue (deleted, truncated to zero bytes, or not restored with the store) comes to the same, because a run recreates it, empty, before its retention sweep, so every directory whose last successful backup predates the loss is then aged from the date in its name. This age-based sweep runs for every rotation policy vmbackup recognises — `accumulate` and `never` included — because count-based (Tier 1) retention only enumerates the current policy's own format: no policy sheds old-format orphans through the count-based tier. (The exception is a VM whose configured policy is not one of the five known policies and which no exclusion pattern matches: the sweep skips it, and no retention tier removes that VM's backups until the value is corrected — see [Unrecognised rotation policy values](#unrecognised-rotation-policy-values).) Since `accumulate` and `never` mint no period directory of their own, any period directory such a VM still holds is a stranded leftover from a former policy. But eligibility is not removal. In this automatic sweep the keep-last guard, for the VMs the sweep covers, can hold a last period directory back only for a VM that no `EXCLUDE_PATTERNS` entry matches and that is a `daily`, `weekly` or `monthly` VM, or an `accumulate` VM in which it finds no `*.data` file directly under `<vm>/` or whose directory it cannot read; for a `never` VM or a VM that an `EXCLUDE_PATTERNS` entry matches, or an `accumulate` VM whose directory it can read and in which it finds at least one, it holds none back, so every stranded directory is eligible, the last one included, subject to the other guards. For `daily`, `weekly` and `monthly` the guard counts period directories and refuses to remove one that is the only period directory the VM holds, or any at all if it cannot list the VM's directory; since the sweep only ever considers orphans, the first can happen only when the VM has no directory in its current policy's format. For an `accumulate` VM the guard looks for the flat chain the VM's backups go into, which lies beside the stranded directories rather than among them, and it takes any `*.data` file directly under `<vm>/` as that chain — it checks only that such a file exists, not how old it is or which chain it belongs to. That is why it holds none back where it finds one: where such a chain exists, the VM keeps a backup — that flat chain — once its last stranded directory goes. But because only the file's existence is checked, a `*.data` file left from an older chain lets the last stranded directory go even when that directory holds the VM's newest backup, for example after a move from `accumulate` to a periodic policy and back with the old flat chain still in place. With no `*.data` file directly under `<vm>/`, for example before the VM's first backup under `accumulate`, the VM is still being backed up but has not yet written that chain, so the guard falls back to counting period directories and keeps the last remaining one until the chain is written; it falls back to that count as well if it cannot read the VM's directory. When the backup of a shut-off VM backed up under `accumulate` goes ahead, for example because its disks changed after its last backup, the backup first clears the VM's directory for a fresh full backup, but leaves every period directory in it in place, stranded ones included, and its `.archives/`, for this sweep to keep or remove by its usual rules once that backup succeeds. A `never` VM — which includes any VM matching an `EXCLUDE_PATTERNS` entry, whatever policy it is otherwise given — never acquires a backup of its own, so holding a stranded directory back would protect a copy that can never be refreshed. Where the guard holds none back for a directory that is, by its count, the VM's last period directory, the run logs an INFO line beginning `Keep-last does not hold` that names the VM, the directory, the policy the guard went by (`never` for a VM matched by an `EXCLUDE_PATTERNS` entry) and the reason; the checks after the guard can still hold that directory back. The guard recounts the VM's period directories each time it considers one, so a real run, which removes directories as it goes, logs the line at the directory the sweep reaches once the VM has no other period directory left; a dry run leaves every directory in place, so for this line its count never drops, and it logs the line only for a VM that holds at most one period directory when the sweep starts — a preview does not flag a VM whose last period directory a real run would reach only after removing others. Beyond the keep-last guard a stranded directory is still only eligible: the age window and the safety check each still apply, and `--dry-run` still leaves everything in place; whether the directory has been replicated plays no part (see [Retention and Replication](#retention-and-replication)). The `period:` target of `--prune` has a keep-last guard of its own, which does not depend on the VM's policy — see [On-Demand Cleanup](#on-demand-cleanup---prune). This sweep of orphaned period directories only ever removes period directories, and an `.archives/chain-*` nested inside a reclaimed period directory goes with it. A flat chain and an `.archives/` directly under `<vm>/` are left to the step described next, which reclaims them only for a VM switched away from `accumulate`; an `accumulate` VM's own are never touched by either, for as long as the VM is in libvirt (for one that is not, see [Backup Directories Whose VM Is Not in libvirt](#backup-directories-whose-vm-is-not-in-libvirt)).

> **Edge case: a failed backup can outlast the last good one.** The keep-last guard counts period directories, not good backups, and a directory the catalogue holds no successful backup for is aged from the date in its name (see the note above). Together they allow the sequence below. It needs all of these: a VM shut down and its policy changed, the backup that follows fails after writing at least one of the VM's disks, the policy is changed again before any backup succeeds, and the VM then stays shut down and untouched for the whole age limit. The failure is reported in that night's email; the nights after it report a skip. An example, with the default `RETENTION_ORPHAN_MAX_AGE_DAYS=90`:
>
> | Date | What happens | Directories under `web01/` afterwards | What the catalogue records |
> |---|---|---|---|
> | 1 March | `web01` is on `monthly`; that night's backup succeeds. | `202603`, a good backup | `202603`: last successful backup 1 March |
> | 2 March | You shut `web01` down and change it to `weekly`. Its disks changed after its last backup, so that night backs it up into a new directory. The backup writes the first disk, then fails on the second, on every retry. | `202603`, and `2026-W10` holding the first disk only | `2026-W10`: no successful backup |
> | 3 March | You change `web01` to `daily`. Each night now compares the disks with the newest backup file, the failed backup's first disk, finds them unchanged, and skips `web01`. | (no change) | (no new backup) |
> | 30 May | The leftover-directory sweep for `web01`: `202603` is 90 days past its last successful backup, so it is due. `2026-W10` has no successful backup on record, so it is aged from the date vmbackup reads in its name, 8 March (for a weekly name it counts from 4 January, one week for each week after the first, which is not always the week's Monday): under 90 days, so it stays for now. `web01` holds two directories, so keep-last lets `202603` go. | `2026-W10` | `202603` deleted |
> | Early June on | `2026-W10` has now reached the age limit, 90 days after 8 March, but it is `web01`'s last directory, so keep-last holds it. | `2026-W10`, a failed backup | (nothing new) |
>
> `web01` ends up holding only the failed backup; the good one from 1 March is gone. Before 0.6.3 a directory with no record counted as 9,999 days old, so both were due on the same night, and which one went first depended on the order the sweep reached them in. To stay clear of it, follow up a failed backup of a VM you are leaving shut down: start the VM, or set `SKIP_OFFLINE_UNCHANGED_BACKUPS=false` for one run, so that it is backed up successfully under its current policy.

**The sweep's summary line, and what a preview names.** The sweep of a VM's orphaned period directories closes with one INFO line, `<vm> orphan retention: deleted=<n> aging=<n> protected=<n> failed=<n> kept=<n> would_remove=<n>`, logged when any count but `failed` is above zero. `deleted` counts the directories it removed; `kept`, those a guard held back: keep-last, the protection flag and, for a backup directory whose VM is not in libvirt, a protection flag that cannot be read or a symbolic link in place of a period directory; `would_remove`, those a preview named in a `[DRY RUN] Would remove orphan` line; `aging` and `protected`, those held for their age, between the minimum and the maximum age and under the minimum; and `failed`, those whose removal was refused, by the safety check for example, or failed. A `--dry-run` previews the sweep only where a real run reaches it without a backup first: for a VM the run skips or excludes, and for a backup directory whose VM is not in libvirt. For a VM the run backs up, the sweep follows the backup, a step a dry run does not reach, so a `--dry-run` names nothing there and logs no summary line, although a real run can remove that VM's due directories (the **Orphan retention** note under vmbackup.conf — Main Settings says the same); `RETENTION_ORPHAN_DRY_RUN=true` previews the sweep for every VM. Where a preview runs, it reports `deleted=0`, names the directories a real run from the same starting state would remove and keeps those it would keep, the VM's last directory included: where keep-last decides, it leaves out of its count the directories a real run would already have removed by then — those the preview named earlier in the sweep and, under `--dry-run`, the empty period directories the stub cleanup only names — and under `--dry-run` it allows for the archive a real run makes first when the live chain of an `accumulate` VM the run skips has reached `ACCUMULATE_HARD_LIMIT`. A directory kept that way gets the real run's `Refusing to delete last period` WARN and, under `RETENTION_ORPHAN_DRY_RUN=true`, its `skip` row in `retention_events` (`preserve_reason` `last_period`). Two limits remain where a preview runs. Under `--dry-run` a preview does not allow for the period directories count-based (Tier 1) retention removes first, which matters only with the VM's retention limit (`RETENTION_DAYS`, `RETENTION_WEEKS` or `RETENTION_MONTHS`) set to `0`: it can then name the VM's last directory, which a real run keeps. And for a VM in libvirt the sweep takes its orphaned directories in the sort order of the locale it runs under, so a preview run under a different locale (`LANG`, `LC_COLLATE` or `LC_ALL`) from the nightly run's can disagree about which of two orphaned directories with different name formats, a weekly one and a daily one for example, is the VM's last.

#### Stranded `accumulate` Chains

An `accumulate` VM keeps its live chain directly under `<vm>/` — the flat chain — and its archived chains in `<vm>/.archives/`. When its rotation policy is changed to `daily`, `weekly`, `monthly` or `never` (`never` whether it comes from a `VM_POLICY` entry, the instance default or an `EXCLUDE_PATTERNS` match), nothing moves them: the new policy backs up into a period directory, or, for `never`, not at all. Before 0.6.3 nothing looked at them again either — Tier 1 and the `ACCUMULATE_RETAIN_POINTS` cap act only on a VM's current policy, and the period-directory sweep above only on period directories — so they stayed for as long as the VM existed. Tier 2 now reclaims them, in `_stranded_accum_pass()`, which `run_orphan_retention_for_vm()` runs before its period-directory sweep. `RETENTION_ORPHAN_ENABLED=false` turns it off with the rest of Tier 2.

**Correcting a misspelt policy value is such a change.** A VM whose configured policy value is not recognised is backed up under `accumulate`, and the catalogue records its backups under `accumulate` (see [Unrecognised rotation policy values](#unrecognised-rotation-policy-values)). Once the catalogue holds a successful one, correcting the value to `daily`, `weekly`, `monthly` or `never` is therefore recorded as a change away from `accumulate`, and the flat chain and `<vm>/.archives/` that this step then reclaims, under the rules below, include every backup taken while the value was unrecognised. To keep those backups, copy them outside the VM's folder before correcting the value.

**Which VMs.** Only a VM whose configured policy is exactly `daily`, `weekly`, `monthly` or `never` and whose folder, a real directory, holds a `*.data` file directly under `<vm>/` or a `<vm>/.archives` entry. Any other VM is left alone without a log line. A VM whose configured policy is `accumulate` is never touched by this step, at any age and whatever the catalogue records. Of the VMs with one of those four policies, one whose folder cannot be resolved (`BACKUP_PATH` not absolute, or its folder name not derivable) or cannot be listed gets one ERROR, and nothing is removed.

**Age: from the change, as the catalogue records it.** The chain is reclaimed once the change is `RETENTION_ORPHAN_MAX_AGE_DAYS` old or more — whole days since the change, the same setting period directories use. The age comes from the backup catalogue only, from two records of the change that must agree: the `policy_change` row in `config_events` that sets `rotation_policy` from `accumulate` to the new policy, and the VM's first successful backup after its last `accumulate` one (its first `vm_backups` row with status `success`), which must carry the new policy and belong to the same run. Whatever runs came before that backup do not count: a run that skipped the VM (shut off and unchanged, or its lock held), a run that failed before its backup, or a run that recorded the change and then failed its backup. With no successful backup since, a VM changed to `never` is aged instead from the `policy_change` row that sets `rotation_policy` from `accumulate` to `never` and was recorded by the first run of its latest stretch on `never`: the first run that excluded it after its last `vm_backups` row under `daily`, `weekly` or `monthly` (with none, after its last `accumulate` one). That holds unless the run doing the check has itself recorded a move back from `never` — the night of the VM's first successful backup after one, whose own `vm_backups` row is written after its retention: the chain is then kept and reported that night. The age runs from the `policy_change` row's timestamp. Nothing else sets it: not file times, which can only veto a removal (below), and never the date in a directory's name that a period directory without a recorded backup is aged from. Both `RETENTION_ORPHAN_MAX_AGE_DAYS` and `RETENTION_ORPHAN_MIN_AGE_DAYS` must be whole numbers of days, digits only, read in base 10 (`010` is ten), with the minimum below the maximum. Otherwise nothing of the chain is removed: a pair Tier 2's existing check rejects stops Tier 2 for the VM with its `Config error` WARN, as before, and for any other invalid value this step logs one ERROR naming the setting(s), for each VM it would have considered.

**The last copy.** For a VM now `daily`, `weekly` or `monthly`, nothing is reclaimed until the catalogue records a successful backup after its last `accumulate` one and `<vm>/` holds a period directory: until then the stranded chain may be its only backup (WARN, `no_newer_backup`). A VM now `never` sheds everything, the last copy included — as it does its period directories: it never takes another backup, so holding the last one back would protect a copy that can never be refreshed.

**Kept and reported.** When the catalogue cannot establish the change, the chain is kept, and each time retention runs for the VM it logs a WARN naming the VM and the condition that failed and records a `skip` row, `flip_unestablished`. In the first case below that lasts until the VM's first successful backup under the new policy; in the others, until an operator acts — removes the chain by hand after checking it, or switches the VM back to `accumulate`. That happens:

- **Until the VM's first successful backup under the new policy**, unless it is changed to `never` first (above). The runs before that backup do not date the change, whatever they recorded: under the default `SKIP_OFFLINE_UNCHANGED_BACKUPS=true` an unchanged shut-off VM is skipped every night, and a run can also skip the VM because another process holds its lock, or fail it before or during its backup. This is the usual outcome for a VM that is powered off when its policy is changed. A VM moved back from `never` before such a backup is kept and reported until that backup too. After it, the chain is aged from the change that backup's run recorded.
- For a change to `never` made before vmbackup recorded such changes (0.6.2 and earlier did not).
- For a VM that another config instance sharing the same `BACKUP_PATH` has also backed up (each instance needs its own `BACKUP_PATH`; see [Configuration Files Reference](#configuration-files-reference)): this instance cannot see the other's policy for that VM, so it never reclaims the chain. The same holds after an instance is renamed while keeping its `BACKUP_PATH`: its older records carry the old name.
- With no catalogue, or an unreadable one; after a change back to `accumulate` recorded later; or when the times do not add up (the last `accumulate` backup recorded after the change, or the change recorded in the future).
- When the catalogue records no backup of the VM under `accumulate` at all — for example after the catalogue was lost and recreated — or records the first backup after the VM's last `accumulate` one under a policy other than `daily`, `weekly`, `monthly` or `never`. A misspelt policy value can cause either: versions before 0.6.3 wrote a misspelt VM's backups to its top-level folder and recorded them under the value as typed (see [Unrecognised rotation policy values](#unrecognised-rotation-policy-values)). If the value is corrected before 0.6.3 or later has backed the VM up successfully under the misspelt value, those files are kept this way, and the WARN, which calls them the VM's `accumulate` chain, and the `flip_unestablished` row come back each time retention runs, also for a VM that was never set to `accumulate`; after such a backup, correcting the value is a change away from `accumulate` (above).
- When the VM went away from `accumulate`, back to it, and away again with no successful backup while it was back (it stayed shut off and was skipped, for example, or its backups failed): a run records a policy change against the policy of the VM's last successful backup, so the last change is recorded from that earlier policy, not from `accumulate`, and the change away from `accumulate` is never established. The chain is kept and reported on every run. To have it reclaimed without removing it by hand, put the VM back on `accumulate`, let one backup succeed, then switch it away again.

On the night a successful backup first records a change to `daily`, `weekly` or `monthly` — a move back from `never` included — the report appears once, because that backup's own `vm_backups` row is written after its retention; the change is established from the next run on. A change to `never` is established the night it is made, and stays established while the VM stays `never`. A change recorded by a run whose backup then fails does not date it: the chain is aged from the change as the next successful backup's run records it.

**What is reclaimed.** The `*.data` files directly under `<vm>/`, the chain files beside them (`virtnbdbackup.*.xml`, `vmconfig.virtnbdbackup.*.xml`, `*.cpt`, `*.data.chksum`, `*.qcow.json`, and the NVRAM files `*_VARS.fd`, `OVMF_CODE*.fd` and their `.virtnbdbackup.*` copies — the files [archiving moves](#files-moved-during-archive)), the `checkpoints/`, `tpm-state/` and `config/` directories, and `<vm>/.archives/` whole. Nothing else: period directories (the sweep above handles them), `.full-backup-month`, `.agent-status`, `.tpm-backup-marker`, backup logs, `*.partial` files and every other entry stay. Removal runs in this order: the chain files and directories, then `.archives/`, then the `*.data` files last, so a removal that stops part-way leaves the VM with a `*.data` file or `.archives/` for the next run to take up.

**What holds it back.** Once the change has reached the age limit, each of these in turn keeps everything for the VM that run, and the first that applies is its only report:

| Hold | Rule | Logged; `retention_events` row |
|------|------|------|
| Protection | The VM's `accumulate` `chain_health` row has `purge_eligible=0` (no vmbackup command sets this flag); a flag that cannot be read counts as protected | INFO (WARN when unreadable); `skip`, `protected` |
| Newer backup (`daily`, `weekly`, `monthly` only) | See the last copy, above | WARN; `skip`, `no_newer_backup` |
| Path safety | `.archives` is a symbolic link, is not a directory or fails `_is_safe_to_remove()`; a symbolic link anywhere in what would be removed; a listing or size measurement that fails | ERROR; `error`, `safety_check_failed` |
| Newer than the change | An entry other than a directory, anywhere in what would be removed, modified after the change, or whose time cannot be read | WARN; `skip`, `newer_than_flip` |
| Recordability | Nothing is removed unless its removal can be recorded in the catalogue | ERROR |

A removal that fails logs an ERROR, records `rm_failed`, and stops; what it did remove is recorded, and the next run takes up the rest. Replication plays no part. Period-directory handling is unchanged.

**Previewing it.** `sudo vmbackup --run --dry-run` names the stranded chain a real run would reclaim — `[DRY RUN] Would remove stranded accumulate archives: …` and `[DRY RUN] Would remove stranded accumulate flat chain: …` — for a VM it backs up as well as one it skips or excludes, logs every hold as a real run would, with the two exceptions below, and removes and records nothing. Both come from records a real run writes before its retention and a dry run does not, and neither changes what is removed. The first is the night a VM goes on to `never` with no successful backup since its last `accumulate` one — the night it is changed from `accumulate` to `never`, for example: a real run records the VM's exclusion and then the change before its retention runs, so the change is established that night and the chain is kept, 0 days old, with only a debug line; a dry run records neither, so the catalogue does not establish the change for it, and it logs the WARN that says so instead. The second is the first night a VM moved back from `never` before such a backup is skipped, or backed up: a real run records the skip, or the move back, before its retention, so the change is not established and it logs the `flip_unestablished` WARN; a dry run records neither and judges with no catalogue session of its own, so, where the change to `never` was recorded, it dates the change from that and keeps the chain without a WARN below `RETENTION_ORPHAN_MAX_AGE_DAYS`, or under a hold at or above it. For a VM whose backup it simulates it takes the period directory that backup would create as present, and counts nothing else of that backup. Unlike its period directories, then, the stranded chain of a VM the run backs up is previewed too. With `RETENTION_ORPHAN_DRY_RUN=true` a real run only previews the stranded chain, logging the same lines, for every VM — backed up, skipped or excluded alike, as it does their period directories (above) — and `--dry-run` names the same targets whether the setting is on or off.

**Upgrading.** Nothing happens for a VM that is still `accumulate`. For a VM switched away before the upgrade whose change the catalogue records, the first run after upgrading reclaims the chain if the change is already old enough, subject to the holds above. Run `sudo vmbackup --run --dry-run` first — once per config instance, adding `--config-instance <name>` for any other than `default` — to see each one named. The limits of this step are listed under [Known Issues](#a-vm-switched-away-from-accumulate).

#### Backup Directories Whose VM Is Not in libvirt

Every tier above runs for a VM that libvirt lists. A directory under `BACKUP_PATH` whose VM has been renamed or deleted in libvirt was therefore passed by silently, and its backups stayed for as long as it existed. A full session now checks for such directories, reports each one every night with a countdown, and once `RETENTION_ORPHAN_DIR_GRACE_DAYS` (default 7) has run out reclaims its period folders through Tier 2, with trigger `orphan_dir`, and with them what vmbackup itself wrote at the top level of the directory — for a VM on the `accumulate` policy, whose backups lie there, its whole chain and its `.archives/`. Content vmbackup did not write is kept, and a directory that holds any stays and keeps being reported. The directory itself is removed once it is empty.

**In short: what is deleted, when, and after what warning.** Deleted: every period folder in the directory, and every entry at its top level that carries one of vmbackup's names and kinds (the list under "Which entries are vmbackup's own", below). When: in the first real full session at or after the moment the countdown runs out, which is `RETENTION_ORPHAN_DIR_GRACE_DAYS` times 24 hours after it started, so never earlier than that many days after the first real full session that found the VM missing. The date on the directory's line is that moment's date, so a session earlier on that day still shows `0 days` and leaves everything in place ("The count", below). The warning: one WARN line in the log from every full session until then and, in every report email a run sends, the same entry, each giving the days remaining and the date. Kept: whatever vmbackup did not write, and everything in a directory the session cannot be sure about (the reasons below). To keep a directory's backups, restore or redefine its VM in libvirt, move the directory out of `BACKUP_PATH`, set `RETENTION_ORPHAN_ENABLED="false"`, or raise the grace period; a file of your own placed in the directory keeps only that file and the directory, not the backups.

**When it runs.** Once in every full session — `vmbackup --run` without `--vm`, real or `--dry-run` — after the per-VM loop and before replication and the email report, so a stop or a timeout during replication cannot lose that night's report. A `--vm`, `--replicate-only` or `--prune` session does not run it. Neither the check nor the reclaim changes the session's exit code, final status or per-VM results. A session the pre-flight checks abort runs no check and reclaims nothing, like every other retention tier: once free space is below the abort threshold (`DISK_ABORT_PCT` / `DISK_ABORT_GB`), clear such directories by hand with [`--prune`](#on-demand-cleanup---prune).

**The libvirt listing.** The check takes its own listing (`virsh list --all --name`) and uses it only when virsh exits 0, names at least one VM, and vmbackup can derive the folder name of every VM it names. Otherwise it logs one WARN — `Backup directories not checked against libvirt this session: <reason> - none is reported as missing its VM and no absence record changes` — and nothing is checked, recorded or removed that night.

**Which directories it checks.**

- Every directory directly under `BACKUP_PATH` that is not a symbolic link, except `lost+found` and the product's own `_state`, `_archive` and `__HOST_CONFIG__`, which are never checked. `BACKUP_PATH` belongs to vmbackup: each such directory is treated as a VM's backup directory — one whose name begins with `_` or `.` only as the next point says.
- A directory whose name begins with `_` or `.` only when a VM name maps to it through vmbackup's folder naming (below): a name libvirt lists, or one in the catalogue's backup records. vmbackup itself writes such a directory for a VM named `_x` or `.x`, or for one whose first character it replaces (`[lab] web` → `_lab__web-<hash>`). Any other such directory is left alone.
- When the catalogue's VM names cannot all be read and mapped, such a directory that no listed VM maps to is decided by the backup records lying inside it. Failing that, it is left alone that night with a WARN naming it (`Could not tell whether <path> is a VM's backup directory …`), and no absence record is closed as gone that night.

**Present or not.** A directory is present when its name is the folder name of any VM libvirt lists, whatever that VM's state, policy or result that night: the folder name vmbackup derives now (the VM name itself when it holds only letters, digits, `.`, `_` and `-`; otherwise the name with every other character replaced by `_`, followed by `-` and a short hash of the name) or the older form without the hash (the legacy slug). Names are compared exactly, byte for byte. Every other directory checked is reported with one WARN:

```
Backup directory <path> belongs to a VM that is not in libvirt (VM '<name>'): <status>
```

`<status>` is either `<N> day(s) remaining until its backups are deleted (on or after YYYY-MM-DD)` — while `RETENTION_ORPHAN_DRY_RUN=true`, under which the reclaim only previews, `<N> day(s) remaining until its backups would be deleted (on or after YYYY-MM-DD) - preview only: RETENTION_ORPHAN_DRY_RUN=true` — or `will not be deleted automatically - <reasons>`. When the directory holds content vmbackup did not write (below), either form is followed by `; content vmbackup did not write (<N> top-level entries) is not deleted automatically` — `(1 top-level entry)` for one — and an INFO line beside the WARN names the first five of those entries: `Backup directory <path> holds <N> top-level entr(ies) that vmbackup did not write; they stay as they are: '<name>', '<name>', ...`. While the countdown is switched off for the session (`RETENTION_ORPHAN_ENABLED="false"`, or an invalid `RETENTION_ORPHAN_DIR_GRACE_DAYS`), when no directory is counted down or reclaimed, the line carries its earlier note instead: `; its non-period content (anything other than period folders) is not deleted automatically`, for a directory that holds anything but period folders. A path or name holding a control character is shown in `printf %q` form, so each directory keeps to one line. The VM name comes from the catalogue's backup records: the one VM name of the rows lying inside the directory; with no row inside it (a tree moved from another `BACKUP_PATH`, for example), the one VM name in the catalogue whose folder name is the directory's; failing both, the directory's own name, when it holds only letters, digits, `.`, `_` and `-`. Anything else — two or more names, a name whose folder is another, no catalogue — leaves the VM name unresolved, and the line shows the directory's name.

**Which entries are vmbackup's own.** The check and the reclaim class every entry at the top level of such a directory by its name and its kind alone — not by its content, its owner or its age:

- **Period folders:** real directories named `YYYYMMDD`, `YYYY-Www` or `YYYYMM`.
- **vmbackup's own entries** — what vmbackup writes at the top of a VM's folder, which for a VM on `accumulate` is its whole live chain:
  - regular files named `*.data`, `*.partial`, `*.data.chksum`, `*.qcow.json`, `*.cpt`, `virtnbdbackup.*.xml`, `vmconfig.virtnbdbackup.*.xml`, `vmconfig.copy.xml`, `*_VARS.fd`, `*_VARS.fd.virtnbdbackup.*`, `OVMF_CODE*.fd`, `OVMF_CODE*.fd.virtnbdbackup.*`, `.full-backup-month`, `.agent-status`, `.tpm-backup-marker` or `backup.*.log`;
  - real directories named `checkpoints`, `config`, `tpm-state` or `.archives`, each with everything inside it (`.archives` holds the archived chains).
- **Content vmbackup did not write:** every other entry, and any entry under one of those names that is not of that kind — a symbolic link, a directory under one of the file names, a file under one of the directory names or under a period folder's name.

Names are matched exactly, letter case included, and a symbolic link is never followed. Period folders and vmbackup's own entries are counted down and removed. Content vmbackup did not write is kept as it is, neither changed nor followed, and a directory that holds any is not removed. Because the name and the kind decide alone, a file of your own whose name matches one of the patterns (`notes.data`, say) counts as vmbackup's and goes with the rest, while a leftover of vmbackup's under any other name (a `*.tmp` file from an interrupted backup, or a disk image under an old-format name such as `*.qcow2`) counts as not vmbackup's and keeps the directory in place; [Known Issues](#backup-directories-of-vms-gone-from-libvirt) lists those leftovers.

**Why a directory gets no count.** `will not be deleted automatically` is followed by every reason that applies, separated by `; `:

- `RETENTION_ORPHAN_DIR_GRACE_DAYS='<value>' is invalid (it must be a whole number from 1 to 999999)` — the session also logs one ERROR;
- `orphan retention is disabled (RETENTION_ORPHAN_ENABLED='<value>')`;
- `the configured rotation policy for its VM name is not recognised (…)` — see [Unrecognised rotation policy values](#unrecognised-rotation-policy-values);
- `the catalogue is unavailable`;
- `a catalogue read failed` — the open absence records or the directory's backup records could not be read, or, with no backup record inside the directory, the catalogue's VM names could not be read (the line then also gives `its VM name is unresolved (the catalogue's VM names could not be read)`); `a catalogue read failed (its absence start cannot be read as a time)` when its record's timestamp is unusable;
- `its VM name is unresolved (<why>)`, where `<why>` names the case;
- `the current time could not be read`;
- `its contents could not be listed`;
- `it holds only content vmbackup did not write` — no period folder and none of vmbackup's own entries, only others: there is then nothing in it for a countdown to run for;
- `it holds only non-period content` — given only while the countdown is switched off (either of the first two reasons), in place of the one above: no period folder, but other entries of any kind;
- `the date its backups can first be deleted could not be computed`.

**The absence record.** Each directory's countdown is its absence record in the catalogue's `config_events` table (there is no schema change): rows with `setting_name` `backup_dir`, `setting_value` the directory's path, `vm_name` its VM name and `triggered_by` `run_stranded_dir_sweep`. A `backup_dir_absent` row (detail `not_in_libvirt`) opens it, and its `timestamp` (UTC) is the absence start. A record opened by a version that also counts down what vmbackup wrote at the top of the directory carries `own_entries` in that row's `applied_to` column; one without it was opened by an earlier version, which counted period folders only (see Upgrading, below). A `backup_dir_cleared` row closes it, with detail `vm_present` (the VM is listed again), `dir_gone` (the directory is no longer there — written only on a night every directory is known: not after an incomplete listing of `BACKUP_PATH`, nor when a `_` or `.` directory is listed and the catalogue's VM names cannot all be read and mapped), `not_counted` (the directory got no day count that night) or `reclaimed` (the reclaim emptied it). The path's latest such row decides. A record opens the first night the directory gets a day count and stays open only while it keeps getting one, so a countdown that resumes starts again at the full grace period. The exception is a night the catalogue could not record the change — unavailable, unreadable, or a failed write, which logs a WARN: the record keeps its start. Rows are written in a real run only. A `--dry-run` reads the records and writes none, so a directory whose countdown no real run has started shows the full grace period.

**The count.** A directory's due instant is its absence start (now, when it has no open record, or when an earlier version's record is not continued: see Upgrading, below) plus `RETENTION_ORPHAN_DIR_GRACE_DAYS` days. The count is the whole days left before that instant, rounded down, so it never shows more days than remain, whatever time of night the check runs; from one night to the next it can drop by two. The directory is due once that instant has passed, and the first real full run at or after it reclaims it. The count can read `0 days` for up to a day before that; nothing is deleted that night. The date on the line is the due instant's calendar date in the host's time zone. `RETENTION_ORPHAN_MIN_AGE_DAYS`, `RETENTION_ORPHAN_MAX_AGE_DAYS` and folder ages play no part. The grace period is read every night, so changing it moves every open countdown: raising it postpones each one, lowering it brings each forward. The count does not read the protection flag (`purge_eligible=0` on the period's `chain_health` row, which no vmbackup command sets). So a directory whose remaining folders are all protected shows `0 days` on its log line every night once due, and the log says why each is kept; so does one whose top-level entries are kept by the protection flag of its VM's `accumulate` chain (the reclaim, step 5). In a real run without `RETENTION_ORPHAN_DRY_RUN=true`, its email entry says instead that it was kept, and why (see The email, below).

**The email.** A real run that sends its email report ends the email with a section listing the same directories. Email must be on (`EMAIL_ENABLED`). A run in which no VM failed is then sent only with `EMAIL_ON_SUCCESS="yes"`, and a run that did not finish, or in which VMs failed and none was backed up, only with `EMAIL_ON_FAILURE="yes"`. A run in which some VMs were backed up and some failed is always sent:

```
--- VMs NOT IN LIBVIRT (2) ---
⚠ VM 'old-web' (/path/to/backups/old-web): 5 days remaining until its backups are deleted (on or after 2026-10-08)
⚠ VM 'lab-db' (/path/to/backups/lab-db): will not be deleted automatically - orphan retention is disabled (RETENTION_ORPHAN_ENABLED='false')
```

The heading gives the number of entries and states no time. Each entry is one line, in the check's order, and mirrors its log line as the check made it, except on the night the reclaim (below) takes the directory up in a real run without `RETENTION_ORPHAN_DRY_RUN=true`. The reclaim runs before the email is built, so that night the entry says what the reclaim did, in place of the countdown:

- `removed in this session, with everything in it` — the directory is gone;
- `not cleaned up in this session: <reasons>` — the reclaim removed none of it: it skipped the directory (steps 1 to 3 below) or refused it as a whole, for the reasons its log lines give;
- `kept in this session: <reasons>` — the directory stays and none of it was removed, for the reasons the log gives, such as a protected folder or chain, a protection flag that cannot be read, a removal that failed, or content vmbackup did not write;
- `partly removed in this session; kept: <reasons>` — some of it was removed and the directory stays, for the reasons the log gives.

Under `RETENTION_ORPHAN_DRY_RUN=true`, which only previews the reclaim, a due directory's entry keeps its countdown. The INFO lines the check logs beside a WARN line (the names of the entries vmbackup did not write, and the notice that a countdown starts afresh) are in the log only. The email is sent after replication, so near a day boundary its count can read one day high by the time it is read; the date is always right. An email that the stop handler builds while the check is still recording can be one entry short of the log; it never prints an entry without its VM name, path or status, and one built while the reclaim is still at work keeps the countdown of each directory the reclaim has not finished with. A night the libvirt listing cannot be used ends the email instead with a `--- VMs NOT IN LIBVIRT (not checked) ---` section of one line, `⚠ Backup directories were not checked against libvirt in this session: <reason>`, giving the reason the log's `not checked against libvirt` line gives, and no directory. A `--dry-run` sends no email, and Slack carries none of this.

**The reclaim.** For each directory the check found due, its VM name resolved, in order:

1. The directory is checked again: still a real directory directly under `BACKUP_PATH`, not one of the names excluded above, and its VM name still maps to it in the same form.
2. The per-VM lock of its VM name is taken, and that of the directory's own name where the two differ (a legacy-slug directory); a dry run only reads them. Then the lock of any VM whose legacy slug is the directory's name is read: a restore of such a VM by its real name holds it. A live holder of any of them — a backup, restore or prune of that VM — skips the directory for the night, with a WARN; the reclaim never waits.
3. libvirt is listed again with the locks held. The listing must be usable as the check's had to be, and no listed VM may map to the directory; otherwise the directory is skipped, with a WARN. So a VM that has come back keeps its backups.
4. Tier 2's wrapper runs in that directory with trigger `orphan_dir`, after an INFO line `Reclaiming backup directory <path> …`: first the existing stub cleanup, as for every other trigger (a period folder with no `*.data` file and no `.archives/` goes as a stub), then every remaining period folder — a real directory named `YYYYMMDD`, `YYYY-Www` or `YYYYMM` — whatever its format or age. Each folder still passes the protection flag, read fail-closed (a folder whose flag cannot be read is kept, with a WARN), and the safety check; keep-last does not apply, since the VM is gone. This step touches period folders only: what vmbackup wrote at the top level of the directory is the next step's, and the [stranded `accumulate` chain](#stranded-accumulate-chains) step does not run here. While orphan retention is disabled, or the rotation policy configured for its VM name is not recognised, a directory never reaches this step: the check gives it no day count, so it is never due, and its WARN line says why. The wrapper repeats both tests as a second safeguard, refusing such a directory with an ERROR. Under `RETENTION_ORPHAN_DRY_RUN=true` the INFO line reads `[DRY RUN] Would reclaim backup directory <path> …`, and each period folder a real run would remove is only named, in a `[DRY RUN] Would remove orphan: …` line, and kept; the stub cleanup still removes stubs.
5. What vmbackup itself wrote at the top level of the directory is removed next, in the same session and under the same locks: its own entries, by the list above, listed again at this moment. This step runs only when the countdown that has run out is one that a version with this step started — the directory's absence record carries `own_entries`; a directory with an earlier version's record that holds any such entry is not due at all, because its countdown has been started afresh (see Upgrading, below). First the protection flag of the VM's `accumulate` chain is read (`purge_eligible=0` on its `chain_health` row for period `accumulate`), fail-closed: a protected chain keeps every one of these entries, with an INFO line, `Keeping what vmbackup wrote at the top level of backup directory <path> (VM '<name>'): its 'accumulate' chain is protected (purge_eligible=0)`, and a flag that cannot be read keeps them too, with a WARN that says so. They are all kept as well, with a WARN, when the directory's entries, or the archived chains in its `.archives/`, cannot be listed. Otherwise the entries go one at a time, a directory with everything inside it. Each is checked once more as it goes: one that is no longer the regular file or the real directory it was listed as is kept, with a WARN, and a directory must pass the safety check. One INFO line then gives the result: `Removed <n> of <N> top-level entr(ies) vmbackup wrote in backup directory <path> (VM '<name>', <bytes> bytes)`. A removal that fails, or a directory the safety check refuses, logs an ERROR beginning `Could not remove <entry> from backup directory <path>` and ends the step for the session: what it had already removed stays removed and recorded, the directory stays with its absence record open, and the next full session finds it still due and takes up the rest without a new grace period. Content vmbackup did not write is left as it is. Under `RETENTION_ORPHAN_DRY_RUN=true` this step only previews, after the same checks, in one INFO line: `[DRY RUN] Would remove what vmbackup wrote at the top level of backup directory <path> (VM '<name>', its grace period has run out): <N> entr(ies), <bytes> bytes - '<name>', '<name>', ...`, naming the first five entries.
6. In a real run, once nothing is left in the directory, its record is closed (`reclaimed`) and then the directory is removed. A close that fails leaves the directory, empty, with its record open. If, after the close, the directory cannot be removed — it may have been refilled or removed meanwhile — it stays as it is, with its record closed, so a later session that finds it counts it afresh from the full grace period. Either logs an ERROR. Under `RETENTION_ORPHAN_DRY_RUN=true` none of this happens: a directory left empty is named in `[DRY RUN] Would remove backup directory <path>: nothing is in it`, and every directory is kept with its record open, so it stays due and the reclaim previews it again each night until the setting is turned off. A directory in which only content vmbackup did not write is left is not empty, so it stays, its record still open that night; from the next full session on it is reported as `will not be deleted automatically - it holds only content vmbackup did not write`, with no countdown, and that session closes the record (`not_counted`).
7. The locks it took are released.

A dry run logs `[DRY RUN] Would reclaim backup directory …` and a `[DRY RUN] Would remove orphan: …` or `[DRY-RUN] Would remove stub: …` line for each folder a real run would remove. For what vmbackup wrote at the top level of a due directory it logs the one line of step 5, `[DRY RUN] Would remove what vmbackup wrote at the top level of backup directory <path> (VM '<name>', its grace period has run out): <N> entr(ies), <bytes> bytes - '<name>', '<name>', ...`: how many entries a real run would remove, their size, and the first five names, after the same protection and listing checks a real run makes. It names the directory's own removal (`[DRY RUN] Would remove backup directory <path>: nothing is in it`) only for a directory already empty; for the others, its reclaim line says the directory goes once nothing is left in it. Where a real run would start a directory's countdown afresh (see Upgrading, below), a dry run changes no record and logs one INFO line, `[DRY RUN] Backup directory <path>: a real run would start its countdown afresh from the full grace period of <N> day(s), because its absence record was opened by an earlier vmbackup version, which counted period folders only; …`, which ends by saying that the directory's content stays until the new date. That directory's WARN line then shows the full grace period, and the dry run previews no removal from it.

**Catalogue rows of the reclaim.** In a real run, `retention_events` rows with `triggered_by` `orphan_dir`: a `remove_stub` row for each stub removed, or an `error` row with `rm_failed` for one whose removal fails; for each other period folder a `delete` row (`target_type` `orphan_period`, `retention_limit` the grace period, `age_days` the folder's period age, `freed_bytes`, `action_source` `orphan_retention`) or a `skip` row with `preserve_reason` `protected` or `protection_unreadable`; and an `evaluate` row, `no_orphans`, when no period folder is left for the orphan tier. A folder the safety check refuses gets no row, only an ERROR in the log; nor does a symbolic link found in place of a period folder, which is kept, with a WARN when the link resolves to a directory and without one otherwise. A folder whose removal fails gets an ERROR and no `retention_events` or `file_operations` row, but its `chain_health` row is already marked deleted, because that mark is made before the removal is tried (`chain_status` `deleted`, `restorable_count` 0, `break_reason` `retention_orphan`; a row is added first if it had none), while the folder, or whatever of it could not be removed, stays on disk. A removed folder also gets the usual `file_operations` row and `chain_health` update, and the record its `backup_dir_cleared` row, `reclaimed`. A due directory that holds no period folder at all, such as a deleted `accumulate` VM's, writes the `evaluate` row, `no_orphans`, in each session that reclaims it.

What step 5 removes is recorded for the directory as a whole, not entry by entry, also with `triggered_by` `orphan_dir`: one `retention_events` `delete` row with `target_type` `orphan_dir_entries` (`target_path` the directory, `target_period` and `rotation_policy` both `accumulate`, `retention_limit` the grace period, `current_count` the number of entries removed, `freed_bytes` their size as measured before removal, `action_source` `orphan_retention`); one `file_operations` row (`operation` `delete`, `file_type` `flat_chain`, the same bytes); and in `chain_events` one `chain_deleted` row for each archived chain, a real directory `.archives/chain-*`, that went whole with `.archives` (`period_id` `accumulate`, `chain_id` the chain's directory name, its restore points and size as measured before removal, `archive_reason` `retention_orphan`). When the protection flag keeps the entries, a `skip` row with the same `target_type` and `preserve_reason` `protected` or `protection_unreadable` is written instead. A removal that fails, or that the safety check refuses, gets no row of its own: the `delete` row covers what that pass did remove, and the ERROR is in the log. The pass that removes the last of these entries, the only pass of an ordinary reclaim or a later one after a failure, also marks the VM's `accumulate` row in `chain_health` deleted (`chain_status` `deleted`, `restorable_count` 0, `break_reason` `retention_orphan`). That row is only ever updated, never added, and it is left as it is while the VM name's other directory under `BACKUP_PATH`, its hashed folder name beside the older form without the hash, still holds any of vmbackup's own entries or cannot be listed. The `chain_deleted` rows and that mark are written by the pass that removes the entries and by no later one: where the catalogue cannot be read or written at that moment, they stay unwritten.

A dry run writes none of these. Under `RETENTION_ORPHAN_DRY_RUN=true` a real run writes the `remove_stub` rows of the stubs it removes and each `skip` row as usual, records each period folder it holds back as a `delete` row with `success=0`, records what step 5 holds back the same way, in one row (`target_type` `orphan_dir_entries`, `current_count` the number of entries, `freed_bytes` their size), and writes no `file_operations` row, `chain_events` row, `chain_health` change or `backup_dir_cleared` row for what it holds back.

**Replicas.** What the reclaim removes, a period folder or what vmbackup wrote at the top of the directory, also leaves `mirror`-mode replicas at that night's replication, as every retention deletion does; a replica in a mode that never deletes keeps it: a local replica in `accumulate` sync mode, or a cloud replica in `accumulate-all` or `accumulate-valid` sync mode.

**The countdown is wall-clock time** from the night it opened. It runs on through nights the check cannot see — the host down, or a libvirt listing that cannot be used, when the log carries the `not checked against libvirt` line and the email, in place of the directories' entries, a `VMs NOT IN LIBVIRT (not checked)` section that says they were not checked, and why. A directory whose grace period ran out meanwhile is due on the next night that sees it. Before taking a host or libvirt down for longer than the grace period while a countdown runs, set `RETENTION_ORPHAN_ENABLED="false"` or raise the grace period. The countdown also relies on the host clock: a record opened while the clock is behind starts in the past, so keep the host's time synchronised.

**Upgrading.** On a host where a directory under `BACKUP_PATH` has no VM in libvirt, the first real full run after upgrading starts that directory's countdown, where it can be counted, and its period folders, and what vmbackup wrote at its top level, can be deleted `RETENTION_ORPHAN_DIR_GRACE_DAYS` days later, whatever their age; nothing is deleted on that first night. `sudo vmbackup --run --dry-run` — once per config instance, adding `--config-instance <name>` for any other than `default` — names each such directory with its countdown and, on a night one is due, each folder a real run would remove and, in one line, what it would remove from the top of the directory. To keep a directory's backups, restore or redefine its VM in libvirt, move the directory out of `BACKUP_PATH`, set `RETENTION_ORPHAN_ENABLED="false"`, or raise the grace period. The limits of this check are listed under [Known Issues](#backup-directories-of-vms-gone-from-libvirt).

**Upgrading from a version that counted period folders only.** The check came in during the 0.6.3 release candidates, and at first it counted down and reclaimed period folders only. On a host that ran such a version, the first real full run on a version with step 5 treats each directory it finds without a VM as follows:

- One that holds any of vmbackup's own entries and has a countdown the earlier version started: that countdown is not continued. The directory starts a new one at the full grace period, with a new absence record, and everything in it, period folders included, stays until the new date. Its period folders can therefore go up to one grace period later than an earlier log line or email said. Its WARN line and its email entry show the full count and the new date, and one INFO line, in the log only, says why: `Backup directory <path>: its countdown starts afresh from the full grace period of <N> day(s), because its absence record was opened by an earlier vmbackup version, which counted period folders only; …`.
- One that holds any of vmbackup's own entries and had no countdown, because the earlier version reported it every night as `will not be deleted automatically - it holds only non-period content`: it gets its first countdown, at the full grace period, like a directory seen for the first time.
- One that holds period folders and none of vmbackup's own entries: it is not affected. Its countdown carries on from where it was, and its period folders go on the date already shown.

An upgrade from one version with step 5 to another restarts no countdown. A `--dry-run` made after installing and before that first real run changes no record: it shows the full grace period for a directory of the first two kinds, logs the `[DRY RUN]` form of the INFO line for the first, and previews no removal from either.

#### Period Removal Pipeline

Both tiers ultimately call `_remove_period()` or `_remove_orphan_period()`, which follow the same pipeline:

```
_remove_period(vm_name, period_id, dry_run)
  │
  ├── [[ ! -d "$period_dir" ]] → return 0       # Already gone
  │
  ├── _is_safe_to_remove()                        # Safety validation:
  │     ├── Path under BACKUP_PATH?               #   Prevent rm -rf /
  │     ├── Not BACKUP_PATH itself?               #   Prevent rm -rf $BACKUP_PATH
  │     ├── Is a directory?                       #   Sanity check
  │     └── Depth ≥ 2 (VM/period)?               #   Prevent rm -rf vm_dir/
  │
  ├── dry_run == "true" → log + return 0         # Preview only — runs after all guards,
  │                                               # so the preview reflects a real run
  │
  ├── sqlite_mark_chain_deleted()                 # DB: chain_status → 'deleted'
  │
  ├── rm -rf "$period_dir"                        # Filesystem removal
  │
  ├── log_retention_action()                      # Audit: retention_events table
  │
  └── log_file_operation()                        # Audit: file_operations table
```

#### Retention and Replication

Retention never consults replication. Count-based retention (Tier 1), the orphan sweep (Tier 2), the `accumulate` cap and `--prune` remove what their limits and targets select whether or not the catalogue records it as replicated: nothing is kept, refused or warned about for want of a replica, and no `retention_events` row with `preserve_reason = 'unreplicated'` is written. Every other guard applies unchanged. A session's retention runs in its backup phase, before its replication phase, so a backup past its retention limit is removed whether or not a replica holds it yet.

Replication copies the backup tree to each destination and records each destination's run in `replication_runs`, which `--status` and the report email read. It records nothing per VM: `replication_vms` is no longer written (see [SQLite Logging System](#sqlite-logging-system)).

`RETENTION_REQUIRE_REPLICATION`, the setting that made automatic retention keep a period it could not show replicated, was removed in 0.6.3. A value still set — in a config instance's `vmbackup.conf` or in the environment, an empty one included — is ignored, and each run logs one INFO line:

```
RETENTION_REQUIRE_REPLICATION is no longer used and is ignored — retention never depends on replication; remove it from config/<instance>/vmbackup.conf (or the environment)
```

Delete the line, or comment it out in every config instance with `sudo vmbackup --config-prune-removed` (add `--dry-run` to preview).

**After upgrading from a release that had the setting** (0.6.1, 0.6.2 or a 0.6.3 release candidate). From the first run after upgrading, retention removes each backup that was held only because its replication could not be shown, once it is past its retention limit. Where there is a catalogue, its `retention_events` rows with `preserve_reason = 'unreplicated'` record what was held that way. Every period and leftover period folder held has its own rows; the `accumulate` cap of a 0.6.3 release candidate, though, stopped at the first archived chain it could not show replicated, so its rows name only that chain, per VM on each pass — newer chains it would also have removed were held behind it without a row, and the first run after upgrading can remove them too. The rows stay in the catalogue after upgrading, and the targets the last run before the upgrade held carry the latest time:

```bash
sqlite3 -header -column "$BACKUP_PATH/_state/vmbackup.db" "
SELECT vm_name, target_type, target_path, MAX(timestamp) AS last_held_utc
FROM retention_events
WHERE preserve_reason = 'unreplicated'
GROUP BY vm_name, target_type, target_path
ORDER BY last_held_utc DESC, vm_name, target_path;"
```

After installing, and before the next scheduled run, `sudo vmbackup --run --dry-run` (once per config instance, adding `--config-instance <name>` for any other than `default`) logs a `[DRY RUN] Would remove` line for each period, leftover period folder and archived chain that run would remove for a VM it skips or excludes, and, where `ACCUMULATE_RETAIN_POINTS` is set, previews the cap for every `accumulate` VM, one it backs up included, naming each archived chain a real run would remove within the limits given under [Accumulate Archive Retention](#accumulate-archive-retention) — for archived chains the preview, not the query, is the view of what goes. For a VM the run backs up, count-based retention and the orphan sweep of period folders follow the backup, which a dry run does not reach, so the query above is the view of those.

Without a catalogue — an installation with replication configured and no `sqlite3`, which the package requires but a source install can lack — nothing was recorded, so there is nothing to query: retention had been keeping every period folder past its limits, and the first run after upgrading deletes them all. Compare each VM's period folders with its retention limits beforehand to see which.

### Database Audit Trail

Every retention action produces records in multiple tables, providing a complete audit history:

#### `retention_events` — Decision Audit

Records every retention decision, failures included; a dry run writes no row:

```sql
-- Example: Tier 1 deletes an old monthly period
INSERT INTO retention_events (
    session_id, vm_name, action, target_type, target_path,
    target_period, rotation_policy, retention_limit, current_count,
    age_days, freed_bytes, triggered_by, success
) VALUES (
    42, 'web-server', 'delete', 'period',
    '/mnt/backup/vms/web-server/202607',
    '202607', 'monthly', 6, 7,
    210, 5368709120, '_remove_period', 1
);
```

#### `file_operations` — Filesystem Audit

Records every file-level operation (create, move, delete):

```sql
-- Logged alongside the retention_events record
INSERT INTO file_operations (
    session_id, operation, vm_name, source_path,
    file_type, file_size_bytes, reason, triggered_by, success
) VALUES (
    42, 'delete', 'web-server',
    '/mnt/backup/vms/web-server/202607',
    'directory', 5368709120, 'Retention cleanup', '_remove_period', 1
);
```

#### `chain_health` — Lifecycle State

Chain rows persist as tombstones after deletion, recording that the data *existed* and *when* it was removed:

| State | Meaning | Reversible |
|-------|---------|------------|
| `active` | Chain is live, backups appending | N/A |
| `archived` | Chain archived (period rolled, policy change, error recovery) | No — archival is a move |
| `marked` | Soft-marked in DB for pending removal (review/grace window before deletion) | Yes — until the period is removed |
| `broken` | Chain integrity compromised (signal, checkpoint corruption) | No — needs new full |
| `deleted` | Period removed by retention or manual action | No — files gone from disk |
| `purged` | Removed via explicit `--prune` operation | No — files gone from disk |

```sql
-- After _remove_period(), chain_health row becomes:
UPDATE chain_health SET
    chain_status = 'deleted',
    restorable_count = 0,
    break_reason = 'retention',
    deleted_at = '2026-02-17 03:00:00',
    updated_at = '2026-02-17 03:00:00'
WHERE vm_name = 'web-server' AND period_id = '202607';
-- Row is NEVER deleted — it serves as a permanent tombstone
```

**`archive_size_bytes` population (0.6.0):** the chain's archived byte count is now written to `chain_health.archive_size_bytes` at the moment of the archive transition, by both the active-path and the retention-path archive callers. Previously the retention-path caller left the column at `0` until a manual reconciliation ran, so storage reports under-counted archived data for chains rolled by retention. Both callers are now symmetric.

**`archived_at` on live rows (0.6.3):** a row written live — `active` or `broken`, by a backup or by an interrupted backup — now clears `archived_at`. Before, when a backup archived the chain in its period folder, the row kept that archive's `archived_at` after the incoming chain's backup rewrote it `active`, so it read live and archived at once. A row already in that state is corrected the next time a backup writes it.

**`vm_uuid` (0.6.3):** the machine of the chain the row describes — see [Machine Identity Columns](#machine-identity-columns-063).

#### Accumulate Archive Retention Rows

The `ACCUMULATE_RETAIN_POINTS` cap (see [Accumulate Archive Retention](#accumulate-archive-retention)) adds no table or column. Each archived chain it removes writes three rows:

| Table | Row |
|-------|-----|
| `retention_events` | `action='delete'`, `target_type='archive_chain'`, `target_path` the chain's path, `target_period` and `rotation_policy` both `'accumulate'`, `retention_limit` the cap, `current_count` the VM's total restore points before this removal, `freed_bytes`, `triggered_by` `post_backup` or `skipped`, `action_source='accumulate_retention'` |
| `chain_events` | `event_type='chain_deleted'`, `period_id='accumulate'`, `chain_id` the chain's directory name, `chain_location` the chain's path, `checkpoint_count` its restore points, `total_chain_bytes` its size, `archive_reason='accumulate_retention'` |
| `file_operations` | `operation='delete'`, `source_path` the chain's path, `file_type='directory'`, the bytes freed |

A refusal writes a `retention_events` row with `action='skip'` and `preserve_reason` `order_unestablished`, `last_full` or `protected`; a failure writes one with `action='error'`, `success=0` and `preserve_reason` `safety_check_failed`, `move_failed`, `record_failed` or `rm_failed`. Both carry the same `target_type`, cap, total and `action_source` as a removal. The cap changes no `chain_health` row, and a dry run writes no row at all.

#### Stranded Accumulate Chain Rows

Reclaiming a chain stranded by a change away from `accumulate` (see [Stranded `accumulate` chains](#stranded-accumulate-chains)) adds no table or column. A reclaim writes:

| Table | Row |
|-------|-----|
| `retention_events` | One per target: `action='delete'`, `target_type='stranded_archives'` (`target_path` the VM's `.archives/`) or `'stranded_flat_chain'` (`target_path` the VM's folder), `target_period` and `rotation_policy` both `'accumulate'`, `retention_limit` the `RETENTION_ORPHAN_MAX_AGE_DAYS` value, `age_days` the change's age, `freed_bytes` the size removed as measured before removal, `triggered_by` `orphan_retention` (after a backup), `skipped` or `excluded`, `action_source='orphan_retention'` |
| `file_operations` | One per target: `operation='delete'`, `file_type` `directory` (`.archives/`) or `flat_chain`, the bytes freed |
| `chain_events` | One per archived chain removed whole: `event_type='chain_deleted'`, `period_id='accumulate'`, `chain_id` the chain's directory name, `chain_location` its path, `checkpoint_count` its restore points, `total_chain_bytes` its size, `archive_reason='retention_orphan'` |
| `chain_health` | Once nothing of the stranded chain is left, the VM's `accumulate` row is marked `deleted` (`break_reason='retention_orphan'`) |

A refusal writes a `retention_events` row with `action='skip'`, `target_type='stranded_accumulate'` and `preserve_reason` `flip_unestablished`, `protected`, `no_newer_backup` or `newer_than_flip`; a safety refusal writes one with `action='error'`, `success=0`, the same `target_type` and `safety_check_failed`. A failed removal writes an `error` row, `rm_failed`, against the target it failed on. The recordability refusal writes no row. `--dry-run` writes none of these. Under `RETENTION_ORPHAN_DRY_RUN=true` a real run records each removal it holds back as a `delete` row with `success=0`, as the period-directory sweep does, and writes no `file_operations`, `chain_events` or `chain_health` change.

#### Policy Change to `never` Rows

A change of a VM's rotation policy to `never`, a VM newly matched by an `EXCLUDE_PATTERNS` entry included, is recorded by the first real run that excludes the VM: one `config_events` row, `event_type` `policy_change`, `setting_name` `rotation_policy`, `setting_value` `never`, `previous_value` the policy of the VM's last successful backup, `triggered_by` `detect_policy_change`, with the `detail` `VM now excluded from backup by rotation policy never`. The run logs `Policy change detected for <vm>: <previous> → never (VM now excluded from backup)`; a `--dry-run` writes nothing and logs `[DRY-RUN] Policy change detected for <vm>: <previous> → never (would record policy_change in the catalogue)`. The row is written once per change, not once per run. A VM with no successful backup has no previous policy and gets no row, and a change from `never` back to the policy of the VM's last successful backup is not recorded. The row archives nothing and forces no full backup; it dates the reclaim of a chain left by a change from `accumulate` to `never` (see [Stranded `accumulate` Chains](#stranded-accumulate-chains)).

#### Machine Identity Columns (0.6.3)

Backup folders are keyed on the VM's name, so a VM deleted and recreated under the same name backs up into the same folder as the machine it replaced (`vmrestore --list-restore-points` marks the old machine's chains; see "Chains from a different machine" in vmrestore.md). Six nullable columns record which machine each backup and archived chain came from, and the health a backup's archive keeps for the chain it moved:

| Column | Records |
|--------|---------|
| `vm_backups.vm_uuid` | The domain the backup was for, as libvirt (`virsh domuuid`) reported it. For a backup that reached the backup engine it is read just before the engine's last attempt, so every row of that backup carries the same value; for any other backup it is read when the row is written, so a backup refused before the engine still names the domain whose backup was refused. NULL when libvirt did not answer; an excluded VM's row records none. |
| `chain_health.vm_uuid` | The machine of the period's current chain. A backup that reached the engine writes the UUID read just before the engine's last attempt — the value its `vm_backups` row records — and so does the `broken` row an interrupted one leaves. A backup that failed before the engine leaves the value as it was when the row described a live (`active` or `broken`) chain, and sets it NULL otherwise, since the chain in the folder is not that backup's. Archiving the chain leaves the value as it was. |
| `chain_events.vm_uuid` | On the `chain_archived` row a backup writes when it archives the chain in its folder (`archive_trigger` `archive_existing_checkpoint_chain` or `policy_change`): the archived chain's own machine, read from its stored domain XML in the archive directory — the same reading vmrestore uses — never from the catalogue or libvirt. NULL when unknown: no UUID, more than one, or a file that cannot be read. |
| `chain_events.restorable_count`, `broken_at`, `break_reason` | On that same row: the archived chain's health, copied from the period's `chain_health` row as it stood just before the archive, when that row was `active` or `broken` and did not name another machine (its `vm_uuid` NULL, the chain's UUID unknown, or the two equal). NULL otherwise: no row, a row in another state (it described an earlier chain), or a row naming another machine. |

Every other `chain_events` row leaves the four `chain_events` columns NULL, and every row written before the upgrade reads NULL in all six, meaning unknown.

The columns are added in place, without a schema-version change (the schema stays v2.2), the first time this release's vmbackup or vmrestore opens the catalogue for writing: any vmbackup `--run` (a `--dry-run` included), `--replicate-only` or `--prune`, and a vmrestore restore, `--verify` or `--dump`. `vmbackup --status` and vmrestore's `--list` and `--list-restore-points` do not add them. If one cannot be added — the catalogue is not writable by the process, or the change fails, which logs an ERROR — the catalogue still opens, rows are written without the new columns, and the next open tries again. Older releases keep working against a catalogue that has the columns; rows they insert leave them NULL.

Two corrections come with the columns:

- A `chain_health` row written live no longer keeps an earlier `archived_at` (see [`chain_health` — Lifecycle State](#chain_health--lifecycle-state)).
- The `checkpoint_count` of the `chain_archived` row a backup writes when it archives the chain in its folder (`archive_trigger` `archive_existing_checkpoint_chain` or `policy_change`), and `vm_backups.archived_restore_points` for that backup, now count the archived chain's restore points, from the archive directory's own files and the way `vmrestore --list-restore-points` counts them: one per checkpoint of an incremental chain, 1 for a full or copy chain. Before, both were always 0; rows written before the upgrade keep 0. The `chain_archived` row the period-boundary archive writes (`archive_trigger` `period_rotation`) is unchanged: its `checkpoint_count` is the number of files and directories that archive put in the archive directory (a directory moved whole counts once).

The `archive_reason` of that `chain_archived` row is `policy_change` only when the VM's rotation policy changed, and empty for a backup's own archive otherwise (in the retry after a failed attempt, or at `ACCUMULATE_HARD_LIMIT`). Rows already in a catalogue are not rewritten, and nothing in vmbackup or vmrestore reads the reason.

"Which machine did this chain come from?" is answered by `chain_health.vm_uuid` and the `chain_archived` rows' `vm_uuid` ([Report 11](#report-11-which-machine-did-a-chain-come-from)). `vm_backups.backup_path` is a period folder that successive chains share, so it does not identify a chain.

### On-Demand Cleanup (`--prune`)

Standalone on-demand cleanup of backup data — archives, periods, or entire VMs — without running a backup session. Useful for reclaiming space on demand, removing decommissioned VMs, or surgically pruning specific archived chains. See [Usage](#usage) for CLI syntax and options.

#### Targets

| Target | What it deletes | Requires `--vm` | Example |
|--------|----------------|:---:|---------|
| `list` | Nothing — read-only discovery view | No (all VMs) or Yes (single VM detail) | `--prune list` |
| `archives` | All `.archives/` dirs across all periods | No (all VMs) or Yes (one VM) | `--prune archives --vm my-vm` |
| `archives:<period>` | `.archives/` in a specific period only | Yes | `--prune archives:202603 --vm my-vm` |
| `chain:<name>` | One specific archived chain directory | Yes | `--prune chain:chain-2026-01-14 --vm my-vm` |
| `period:<period_id>` | Entire period directory (active chain + archives + config). `<period_id>` must be a period id: `YYYYMMDD`, `YYYY-Www` or `YYYYMM` | Yes | `--prune period:202603 --vm my-vm` |
| `all` | Every period directory of the VM, the last one included, then the VM directory itself if nothing else is left in it (see below) | Yes | `--prune all --vm my-vm` |

**What `all` leaves.** `all` removes, one by one as periods, the folders directly in the VM directory whose names do not start with `_` or `.`; the keep-last guard does not apply. It removes the VM directory only if it is then empty and every removal succeeded. Anything else stays, and keeps the directory: files at its top level, hidden entries such as `.archives/`, and folders whose names start with `_`. The run then logs the WARN `VM directory not empty after period removal (<N> items remain): <path>` and still ends as a success. For a VM on `accumulate`, whose chain lies at the top of its directory with its archives in `.archives/`, `all` therefore removes only the `checkpoints/`, `config/` and `tpm-state/` folders and keeps the chain files and the archives, although the preview's `Space to free:` counts the whole directory.

#### Discovery: `--prune list`

Space-focused discovery view. Shows every purgeable target with its size so the operator can construct a `--prune` command. **All-VMs view** shows per-VM totals (period count, archive count, total size, archive size). **Single-VM view** adds per-period breakdown with individual archive chains and their sizes, plus copy-paste `--prune` commands as `#` comments.

Data sourced from filesystem only (`find`, `du`) — works even if the SQLite DB is missing.

#### Operator Workflow

```
list → choose target → --dry-run → execute
```

1. **Discover** — `--prune list` to see sizes and copy-paste commands
2. **Preview** — `--prune <target> --vm <name> --dry-run` to see what would be removed
3. **Execute** — `--prune <target> --vm <name>` (confirmation prompt, or `--yes` to skip)

#### Safety Guards

| Guard | Behaviour |
|-------|-----------|
| **Keep-last protection** | `period:` target refuses to delete the last remaining period for a VM. Use `all` to remove every period, the last one included (see "What `all` leaves" under Targets above). |
| **Selector validation** | `archives:` / `chain:` / `period:` selectors are validated before any deletion path is built — empty selectors, path separators, and `.`/`..` are rejected fail-closed. `period:` takes a period id only (`YYYYMMDD`, `YYYY-Www` or `YYYYMM`): any other name, such as `.archives`, `checkpoints`, `config` or `tpm-state`, is refused with an error naming it (`Error: Invalid --prune period selector: '<name>'`), the VM's backups are left as they were and the command exits non-zero — a `--dry-run` included, and whether or not the VM has a backup folder. |
| **Per-VM lock** | Prune shares the per-VM lock with backup and restore. An explicit prune of a VM whose lock is held by a live process is refused, naming the holder; an all-VMs sweep skips busy VMs and reports a visible `Skipped (locked): N` count. When a VM's lock file cannot be created — on a full or read-only backup disk, for example — the prune says so, names the lock file, leaves that VM's backups in place and says what to do, and the sweep's `Skipped (locked):` line says how many VMs that was. |
| **Unrecognised rotation policy** | A guard, not a guarantee. Where a VM's rotation policy resolves to a value that is not one of the five known policies, prune refuses it. An explicit prune of that NAMED VM is refused, naming the value, its preview shows a `Space to free:` figure of zero, and the real run exits 1 — the `--dry-run` preview of the same command reports the refusal and exits 0. An all-VMs sweep refuses the VMs it resolves into that state and names each one, and its preview line reflects the exclusion in a dry run as much as in a real one: the description line carries the excluded count and `Space to free:` drops accordingly, so `--prune archives --dry-run` is the way to see which VMs a sweep would refuse. Only the `Refused (unknown policy): N` count waits for the completion summary of a real run. Both paths carry a limit: each judges a VM by the policy that resolves for it at prune time, which is not always the policy written against the name an operator would type, so read refusals as a guard rather than as a complete list. Correcting the value restores normal pruning. The retention assurance is the separate one: no retention tier removes an affected VM's backups until the value is corrected. See [Unrecognised rotation policy values](#unrecognised-rotation-policy-values). |
| **Confirmation prompt** | Interactive Y/N prompt before any destructive operation. Bypass with `--yes`. |
| **`_is_safe_to_remove()`** | Same path safety validation used by automated retention — prevents removal of paths outside `BACKUP_PATH`. |
| **Dry-run logging** | Dry runs are logged (tagged `DRY RUN`) for audit purposes. |

#### Database Audit Trail

All prune operations record audit rows in the same tables used by automated retention:

| Table | What's recorded |
|-------|----------------|
| `chain_events` | `chain_purged` event for each archived chain removed |
| `period_events` | `period_deleted` event when a period is removed |
| `retention_events` | Action, target path, freed bytes, the folder's age (`age_days`, from the date in its own name, whatever policy's format that is), triggered_by=`prune` |
| `file_operations` | Filesystem-level record of each deletion |
| `chain_health` | `chain_status='purged'`, `purged_at` timestamp (tombstone row persists) |

#### Log File

All prune operations log to `<BACKUP_PATH>/_state/logs/vmprune.log` — separate from the main backup session log. Each entry includes timestamp, VM name, target, and bytes freed.

---

### Targeted Backup (`--vm`)

Back up one or more specific VMs without running a full scheduled session. See [Usage](#usage) for CLI syntax, combination rules, and examples.

#### Behaviour

- **VM validation** — each VM in the list is validated against libvirt (`virsh dominfo`). If any VM does not exist, vmbackup exits immediately with an error. No partial backups are started.
- **Policy enforcement** — per-VM rotation policies are respected. A VM with `rotation_policy=never` will be excluded even when explicitly targeted. The operator must change the policy first.
- **Replication skipped** — targeted backups do not trigger local or cloud replication. If replication is needed after a targeted backup, run `--replicate-only` as a separate invocation.
- **Session tracking** — targeted sessions are logged in SQLite with `session_type='targeted'` so they can be distinguished from scheduled full runs in queries and reports.
- **Email report** — the email report fires as normal, showing only the targeted VM(s).
- **Dry-run** — `--vm web --dry-run` works as expected, previewing the targeted backup without writing anything.

---

### Standalone Replication (`--replicate-only`)

Re-run replication without performing a backup. No VMs are processed, no retention runs, no FSTRIM — just the replication phase against existing backup data. See [Usage](#usage) for CLI syntax, scope options, and examples.

#### What Gets Skipped

The following normal-session operations are bypassed entirely:

- `check_dependencies()` — virtnbdbackup/virsh not needed
- VM discovery (`virsh list`)
- FSTRIM optimisation
- Stale qemu-nbd cleanup
- All backup and retention logic

#### Configuration Interaction

Replicate-only respects your existing replication configuration:

| Config state | Behaviour |
|--------------|-----------|
| Local enabled, cloud enabled | Both run (or whichever scope was requested) |
| Local enabled, cloud disabled | Cloud skipped silently if `both`; clean exit if `--replicate-only cloud` |
| Neither enabled | Exit 0 with log message — not an error, respects config |
| `REPLICATION_ORDER` | Honoured (`simultaneous`, `local_first`, `cloud_first`); a value vmbackup does not recognise is treated as `simultaneous` |
| Cancel flag set | Checked before each replication phase — graceful abort |

#### Database & Email

A replicate-only session creates a `sessions` row with `session_type='replicate_only'`. Replication results log to `replication_runs` as usual. No `vm_backups` rows are created.

If email is configured (and `EMAIL_ON_SUCCESS` / `EMAIL_ON_FAILURE` allow it), a report is sent with subject `[VM Backup] Replication Only — hostname — OK|FAILED` (with the shipped `EMAIL_SUBJECT_PREFIX`; with the setting empty it starts `Replication Only`), storage and replication results only (no VM details), and a line noting no backups were performed. A run that did not finish has the subject `[VM Backup] Replication Only — hostname — DID NOT FINISH` instead (see [Replicate-Only Email Format](#replicate-only-email-format)).

---

### Status Reports (`--status`)

Read-only operational reporting against the SQLite database. No locks, no session lifecycle, no log files — `--status` queries the existing database and exits. Runs the lightest possible code path: config load, `sqlite_init_readonly()` (no WAL, no migrations), query, format, exit.

See [Usage](#usage) for CLI syntax and combination rules.

#### Reports

| Report | Command | What it shows |
|--------|---------|---------------|
| Sessions | `--status` | Per-session blocks rendered by job type — backup (VM table), prune (retention summary), replicate-only (per-endpoint table), mixed (`[standard +repl]`) and incomplete. Instance-scoped by default. |
| VM history | `--status --vm web` | Backup history for a specific VM (type, status, size, duration) |
| Failures | `--status --failures` | VMs with failures and failure counts |
| Replication | `--status --replication` | Replication runs (endpoint, transport, status, bytes, duration) |
| Chains | `--status --chains` | Chain health per VM (active, archived, purged, checkpoints) |
| Chain detail | `--status --chains --vm web` | Per-chain breakdown for one VM (period, status, policy) |
| Storage | `--status --storage` | Storage per VM (policy, backup count, avg full/incr, total, current chain) |
| Policies | `--status --policies` | Rotation policy summary (per-VM policy, retention limits, orphans) |
| Restores | `--status --restores` | Restore sessions logged by `vmrestore` (VM, mode, status, exit code, dry-run, duration, target path) |

The outcomes recorded here inherit vmrestore's verified reporting: each ✓ in vmrestore's own summary is confirmed against the actual restored state before it is reported, so a partial or failed restore cannot show up all-green. Details — including the one narrow exception when a backup's configuration is unusable — in [vmrestore.md](vmrestore.md).

#### Options

`--days N` sets the time window in days (default: 1 = today). Applies to sessions, VM history, failures, replication and restore reports. Storage, chains and policies report across all history regardless of `--days`.

`--csv` switches output to CSV with both raw and human-readable columns. Byte values get an adjacent `_hr` column (e.g. `bytes_written,bytes_written_hr`). Duration values get a `_hr` column (e.g. `duration_sec,duration_sec_hr`). The policies CSV includes instance-level context columns (`instance_default_policy`, `instance_retention_limit`, `orphan_max_age_days`, `orphan_min_age_days`). The sessions CSV appends three row-count columns (`vm_rows`, `repl_rows`, `retention_rows`) used for client-side classification. In the policies CSV, `policy` and `instance_default_policy` can carry an `INVALID:` value instead of a policy name — see [Unrecognised rotation policy values](#unrecognised-rotation-policy-values).

`--all-instances` (sessions report only) opts out of the default `CONFIG_INSTANCE` filter and lists sessions from every instance that has written to the active database. The database lives in the instance's `BACKUP_PATH` (`_state/vmbackup.db`), and each instance needs its own `BACKUP_PATH`, so this is useful mainly after an instance has been renamed while keeping its `BACKUP_PATH`: its earlier sessions carry the old name.

#### Output Format

Terminal output is pipe-delimited and passed through `column -t` for aligned columns. Byte values are formatted to human-readable units (GiB, MiB, KiB). Duration values are formatted as `Xm Ys` or `Xs`.

The policies report prints a preamble before the table showing the instance-level defaults:

```
Instance default policy: monthly (RETENTION_MONTHS=3)
Orphan retention: enabled, max_age=90 days, min_age=7 days
```

That is the preamble when the instance default is a known rotation policy; the second line reads `Orphan retention: disabled` when `RETENTION_ORPHAN_ENABLED` is false.

A **third preamble line is printed conditionally**: when the configured instance default (`DEFAULT_ROTATION_POLICY`) is not one of the five known rotation policies. Like the rest of the preamble it is terminal-only — `--csv` prints no preamble at all — and the preamble is only reached when the report has rows to show; a query that matches nothing prints `No matching records.` instead. Whenever the third line is printed, the first line also reports the configured value in the bare `INVALID:<raw>` form and its limit shows as `RETENTION_LIMIT=0`, so all three lines belong to the same case:

```
Instance default policy: INVALID:montly (RETENTION_LIMIT=0)
Orphan retention: enabled, max_age=90 days, min_age=7 days
Configured default rotation policy INVALID:montly is not a known policy - VMs inheriting it are backed up under accumulate, and no retention tier removes their backups until the value is corrected
```

Those lines are report output: the report renders an unrecognised value in the encoded `INVALID:` form described below. The diagnostic vmbackup writes to its log for the same condition is a log message, not a report surface: it carries `printf '%q'` of the raw configured value and no percent-encoding, so one typo appears percent-encoded in the report and in shell-quoted raw form in the log. (While the instance default is unrecognised, the log also still carries an older line, `Unknown rotation policy: <value>`, with the value as typed, for each VM backed up.) `RETENTION_LIMIT` on the first line is not a setting you can configure — it is the placeholder the preamble shows when no policy-specific limit applies, which is what an unrecognised default has always rendered; there is no knob of that name to go looking for. Per-VM rows carry the condition in their own `policy` cell. See [Unrecognised rotation policy values](#unrecognised-rotation-policy-values) for the value domain these forms belong to and how to decode them.

If a query returns no data, `--status` prints `No matching records.` to stderr and exits 0.

#### Unrecognised rotation policy values

A rotation policy value that is not one of the five known policies (`daily`, `weekly`, `monthly`, `accumulate`, `never`) — a typo in vm_overrides.conf, or in `DEFAULT_ROTATION_POLICY` — is reported rather than obeyed wherever it applies to a VM. A VM it applies to — one that no exclusion pattern matches; an excluded VM's override is never used to choose its policy — is still backed up, under the hard-coded safe default `accumulate` (specifically `accumulate`, not the configured instance default: `accumulate` backs up into the VM's own top-level directory, which is where earlier versions already sent a misspelt VM's backups, so a VM that was already misspelt keeps its backup directory), and no retention tier removes that VM's backups until the value is corrected. As with any change of a VM's effective policy, the first backup after the change starts a fresh chain with a full backup.

**Correcting the value is a change away from `accumulate`.** The catalogue records such a VM's backups under the policy actually applied, `accumulate`, so once it has recorded a successful one, correcting the value — the VM's entry in vm_overrides.conf, or `DEFAULT_ROTATION_POLICY` for every VM that inherits it — to `daily`, `weekly`, `monthly` or `never` is recorded as a change from `accumulate`. The VM's flat chain and `<vm>/.archives/`, every backup taken while the value was unrecognised included, are then a [stranded `accumulate` chain](#stranded-accumulate-chains): Tier 2 removes them once the change the catalogue records for the correction is `RETENTION_ORPHAN_MAX_AGE_DAYS` days old, for `daily`, `weekly` or `monthly` only once the VM also has a successful backup under the new policy and a period folder, and subject to the rest of the rules there. To keep those backups, copy them outside the VM's folder before correcting the value. Correcting it to `accumulate` is no change of the policy applied, and nothing is reclaimed.

The policies report is where this becomes visible, so two of its columns have a value domain wider than the five policy names:

| Column | Value when the configured policy is unrecognised |
|--------|--------------------------------------------------|
| `policy` (terminal table, and CSV column 2) | `INVALID:<raw>-><effective>` — the configured value, then the policy actually applied, e.g. `INVALID:weekley->accumulate`. A VM has both, so both are named. |
| `instance_default_policy` (CSV column 10) and the first preamble line (terminal) | bare `INVALID:<raw>`, e.g. `INVALID:montly`. At instance level there is no per-VM effective value to name, so this shape carries no arrow. |

A legitimate `never` is a known policy and is never flagged — including the `never` a VM matching an `EXCLUDE_PATTERNS` entry returns by design.

**Encoding.** `<raw>` is the value exactly as configured, so it can contain anything an operator typed, and it is encoded before display, in this order: `%` to `%25` **first** (encoding the escape character before anything else is what makes the encoding reversible), then `|` to `%7C`, `>` to `%3E`, `,` to `%2C`, `"` to `%22`, and the result is finally passed through `printf '%q'`. Only the `%25` step is order-sensitive — it is encoded first and must be decoded last; the other four substitutions are independent of each other. The report has one value domain as a result: the same `INVALID:` forms appear in the terminal table, in the terminal preamble and in CSV.

**Decoding, and the two surfaces are not equally parseable.** The terminal table is built pipe-delimited and then aligned with `column -t -s '|'`, which splits the input on `|` *characters*, does no backslash processing, and replaces the delimiters with space padding. That is why a `|` inside the value is encoded as `%7C`: a `\|` produced by `printf '%q'` would not have protected the column. But what reaches the screen is aligned text, not delimited text, and columns can legitimately contain spaces — `vm_name` (column 1) is not `%q`-encoded at all and VM names containing spaces are supported, and `retention_status` (column 8) reads `at limit` or `not at limit` whenever the VM is on a count-based policy with a limit above zero (it shows a dash otherwise, including on an `INVALID:` row). **Read the terminal table; parse `--csv`.** There is no whitespace rule that recovers fields from the rendered table, and this section does not offer one.

What is worth knowing about an `INVALID:` cell on screen is how `printf '%q'` treats whitespace: a literal space becomes `\ `, a backslash followed by a real space that still occupies a space in the output, and a character needing ANSI-C quoting (a tab, a newline) pushes the whole value into a `$'...'` form — which can itself contain an unescaped space, as in `$'week ly\t'`. A trailing-space typo such as `accumulate ` therefore renders as `INVALID:accumulate\ ->accumulate`. Treat the backslash as a hint that the space belongs to the value; it is a reading aid, not a splitting rule.

In CSV the fields are comma-separated, and exactly one of them is routed through an RFC4180 quoter: `vm_name`, column 1, is wrapped in double quotes with any embedded quote doubled when it contains a comma, a double quote or a newline. The remaining fields are interpolated as they stand, so read the file with a real CSV parser rather than `cut -d,`. Column 2 (`policy`) and column 10 (`instance_default_policy`) can then be taken directly, and the reason is the encoding rather than the writer: `,` and `"` are percent-encoded to `%2C` and `%22` before display, so neither field can contain a comma or a quote at all. Those two fields are made safe before they are written rather than quoted afterwards.

To recover the exact string the operator typed, from either surface, undo the encoding in reverse: remove the `printf '%q'` quoting (a `\x` escape stands for the character `x`; a `$'...'` form is a bash ANSI-C quoted string), then `%22` to `"`, `%2C` to `,`, `%3E` to `>`, `%7C` to `|`, and `%25` to `%` **last** — `%25` last is what makes the round trip exact, because `%` was encoded first.

**Operator-facing messages are not encoded this way, deliberately.** The ERROR messages vmbackup logs to report an unrecognised policy, and each refusal it causes, carry `printf '%q'` of the RAW configured value and no percent-encoding (the older `Unknown rotation policy: <value>` line noted above excepted): a value of `we|ekly` is logged as `we\|ekly`, not as `we%7Cekly`. An operator told to fix `we%7Cekly` would grep their configuration for nothing. Percent-encoding belongs to the report, where a value has to survive a column layout; a message has to stay greppable. The report and the log therefore show one typo in two forms — that is the surface difference, not a discrepancy.

**What this promises, and what it does not.** The assurance is the retention one: no retention tier removes that VM's backups until the value is corrected. On the prune path there is a guard rather than a guarantee — `--prune` refuses a VM whose rotation policy resolves to an unrecognised value, naming it (see [Safety Guards](#safety-guards)) — but the guard is keyed on the policy that resolves for that VM at prune time, which is not always the policy written against the name you typed. Correcting the value is what restores normal pruning.

`--status --policies` is where an affected VM is identified, by its `INVALID:` value. One limitation is worth knowing: that report is built from the backup catalogue's chain rows, so a VM that has never been backed up, or whose chains have all been purged, has no row in it, and a query that matches nothing prints `No matching records.` and no table. For those VMs the log and the configuration file are where the typo is visible.

#### Examples

```bash
# What happened today?
sudo vmbackup --status

# Last 7 days of sessions
sudo vmbackup --status --days 7

# Backup history for a specific VM
sudo vmbackup --status --vm web-server

# Any failures in the last 30 days?
sudo vmbackup --status --failures --days 30

# Replication status this week
sudo vmbackup --status --replication --days 7

# Chain health overview (all VMs, all time)
sudo vmbackup --status --chains

# Chain detail for one VM
sudo vmbackup --status --chains --vm web-server

# How much storage is each VM using?
sudo vmbackup --status --storage

# Rotation policy summary with retention status
sudo vmbackup --status --policies

# Restore history — what was restored, when, and whether it worked
sudo vmbackup --status --restores --days 30

# Export failures as CSV for a spreadsheet
sudo vmbackup --status --failures --days 30 --csv

# Export storage as CSV (includes raw bytes + human-readable)
sudo vmbackup --status --storage --csv
```

#### Architecture

Three files, strict separation:

| File | Layer | Responsibility |
|------|-------|---------------|
| `vmbackup.sh` | CLI | Flag parsing, conflict validation, dispatch |
| `lib/sqlite_ro.sh` | Data | Read-only query functions returning pipe-delimited or CSV rows |
| `modules/status_module.sh` | Presentation | Formatting, column alignment, human-readable conversion |

Adding a new report requires one query function in `sqlite_ro.sh`, one `_status_*` function in `status_module.sh`, and one case in the dispatch. No changes to vmbackup.sh flag parsing unless a new sub-mode flag is needed.

---

## Failure Detection & Self-Remediation

### Multi-Layer Detection

Failure detection runs at four stages:

1. **Session startup** — `check_dependencies()` aborts on missing tools, `check_backup_destination()` aborts if the backup path is unwritable, `check_disk_space()` aborts when free space drops below the configured thresholds (`DISK_ABORT_PCT` / `DISK_ABORT_GB`, defaults 20% / 10 GB) and warns at the warn thresholds (`DISK_WARN_PCT` / `DISK_WARN_GB`, defaults 30% / 50 GB), and `cleanup_system_checkpoints_and_locks()` removes stale per-VM lock files whose holding process is dead. Pre-flight failures (unwritable destination, missing scratch dir, low disk) trigger an email report when notifications are enabled.
2. **Per-VM validation** — `pre_backup_hook()` excludes VMs with `policy=never`, `validate_backup_state()` runs 5-phase state analysis, and `prepare_backup_directory()` cleans stale state.
3. **Backup execution** — `perform_backup()` retries with AUTO→FULL conversion on failure, archives broken chains, re-validates, and retries.
4. **Signal handling** — SIGTERM/SIGINT release locks and log recovery guidance. The next run auto-recovers any stale state left behind.

### Self-Remediation Summary

| Problem | Detection | Auto-Recovery |
|---------|-----------|---------------|
| Stale lock file | PID check | Delete if process dead |
| Orphaned QEMU checkpoint | No matching backup data | Delete checkpoint metadata |
| Stale backup metadata | Metadata without data | Delete, force FULL |
| Broken checkpoint chain | Bitmap mismatch | Archive chain, force FULL |
| Incomplete backup | `.partial` files | Clean, force FULL |
| AUTO backup fails | Exit code | Convert to FULL, retry |
| FULL backup fails | Exit code | Retry with delay |
| Script interrupted | Signal handler | Next run recovers |

---

## Security & Permissions

### Permission Model

vmbackup uses **SGID (setgid)** on backup directories so that every new file and subdirectory automatically inherits the `backup` group. No post-hoc `chown` or `chgrp` is needed on individual files.

| Layer | Mechanism | Effect |
|-------|-----------|--------|
| **vmbackup.sh** | `umask 027` | Files: `640` (`rw-r-----`), Dirs: `750` (`rwxr-x---`) |
| **vmbackup.sh** | `ensure_backup_path_sgid()` | BACKUP_PATH gets `root:backup 2750` on first run |
| **vmbackup.sh** | `set_backup_permissions()` | Applies `root:backup` + SGID to directories (recursive sweep) |
| **systemd** | `UMask=0027` | Belt-and-suspenders with script umask |
| **Makefile/dpkg** | `install -m 750/640` | Installed files are not world-accessible |
| **postinst** | `chown -R root:backup /opt/vmbackup` | Group ownership set on install/upgrade |

### How SGID Works

When a directory has the SGID bit set (mode `2750`, shown as `drwxr-s---`):

1. New **files** created inside inherit the directory's **group** (not the creating process's group)
2. New **subdirectories** inherit both the group **and** the SGID bit — propagation is automatic
3. Combined with `umask 027`, files are created as `root:backup 640` and dirs as `root:backup 2750`

This means vmbackup only needs to set SGID once on `BACKUP_PATH` — all subsequent `mkdir`, `touch`, file redirects, and `virtnbdbackup` output automatically inherit `backup` group ownership.

### First-Run Setup

See [BACKUP_PATH Setup](#backup_path-setup) in the Installation section. In short: `mkdir -p` the directory and vmbackup handles the rest.

On first run, `ensure_backup_path_sgid()` detects the directory lacks SGID or backup group ownership and automatically applies `root:backup 2750`. This runs before `init_logging()` so all subdirectories (`_state/`, `_state/logs/`, `_state/temp/`) are created under the correct group.

### Access Groups

See [User & Group Setup](#user--group-setup) in the Installation section for setup instructions.

| Group | Purpose | Grant command |
|-------|---------|---------------|
| `backup` | Read access to all backups, logs, configs, and scripts | `sudo usermod -aG backup <username>` |
| `libvirt` | Read-only virsh access (VM status, `virsh list`, etc.) | `sudo usermod -aG libvirt <username>` |

### What Runs as Root

vmbackup.sh runs as root via systemd (required for libvirt, virtnbdbackup, and TPM access). All child processes — including virtnbdbackup — inherit the `umask 027`. Because BACKUP_PATH and its subdirectories have SGID set, all new files are created as `root:backup 640` automatically.

### Permission Enforcement Architecture

Two functions handle permissions:

**`ensure_backup_path_sgid()`** — runs once at the start of `main()`, before `init_logging()`:
- Checks if `BACKUP_PATH` has `backup` group ownership and SGID bit
- If not, applies `chown root:backup` and `chmod 2750`
- Ensures all subsequent directory creation inherits the correct group
- Logs to stderr since the logging system isn't initialised yet

**`set_backup_permissions()`** — the recursive sweep and safety net:

| Mode | Invocation | Behaviour |
|------|-----------|-----------|
| **Single-target** | `set_backup_permissions "/path"` | `chown root:backup` + `chmod g+s` on the named path |
| **Recursive** | `set_backup_permissions "/path" --recursive` | Uses `find` to apply `chown root:backup` and `chmod g+s` to the entire tree |

**Recursive mode** excludes `tpm-state/` directories (TPM private keys must stay `root:root 600`):

```bash
find "$target_path" \
  -not -path '*/tpm-state/*' -not -path '*/tpm-state' \
  -exec chown root:backup {} +
find "$target_path" -type d \
  -not -path '*/tpm-state/*' -not -path '*/tpm-state' \
  -exec chmod g+s {} +
```

The function is a **no-op** if the `backup` group does not exist on the system (checked via `getent group backup`). All operations suppress errors (`2>/dev/null || true`) so NFS or filesystem permission failures do not abort the backup.

**File modes are never changed by `set_backup_permissions()`** — modes are controlled exclusively by:
- `umask 027` (set at script top, inherited by all child processes including virtnbdbackup)
- Explicit `chmod` calls for security-sensitive files (e.g., `chmod 600` for BitLocker keys, `chmod 640` for TPM metadata)
- `chmod g-s` on `tpm-state/` directories to strip SGID (TPM keys must not inherit backup group)

### Permission Enforcement Points

SGID handles group inheritance automatically. `set_backup_permissions()` is only called in 5 places as bootstrap and safety nets:

| Source File | Function | Target | Mode | Purpose |
|-------------|----------|--------|------|---------|
| `vmbackup.sh` | `main()` → `ensure_backup_path_sgid()` | `BACKUP_PATH` | Single | First-run bootstrap |
| `vmbackup.sh` | `init_logging()` | `STATE_DIR`, log dir, `TEMP_DIR` | Single | Bootstrap before recursive sweep |
| `vmbackup.sh` | `check_backup_destination()` | `BACKUP_PATH` (full tree) | Recursive | Session-start sweep — catches anything created outside vmbackup |
| `vmbackup.sh` | `perform_backup()` | Per-VM backup dir | Recursive | Safety net after virtnbdbackup (external tool) |
| `modules/tpm_backup_module.sh` | TPM backup functions | `tpm-state/` dirs | `chmod g-s` | Strip SGID so TPM keys stay `root:root` |

No modules or library files call `set_backup_permissions()`. All file/directory ownership in modules is handled by SGID inheritance from the parent directory.

### File Permissions Summary

| Path | Owner:Group | Mode | Contents |
|------|-------------|------|----------|
| `/opt/vmbackup/` | `root:backup` | `750` | Install tree |
| `/opt/vmbackup/vmbackup.sh` | `root:backup` | `750` | Main script |
| `/opt/vmbackup/modules/*.sh` | `root:backup` | `640` | Business logic modules |
| `/opt/vmbackup/lib/*.sh` | `root:backup` | `640` | Shared libraries |
| `/opt/vmbackup/transports/*.sh` | `root:backup` | `750` | Transport drivers |
| `/opt/vmbackup/config/default/*.conf` | `root:backup` | `640` | Instance config (conffiles) |
| `/var/log/vmbackup/` | `root:backup` | `750` | Log directory |
| `/run/vmbackup/` | `root:backup` | `750` | Runtime directory (created by the installers; reserved — the product's locks live in `$BACKUP_PATH/_state/locks/`) |
| `$BACKUP_PATH/` | `root:backup` | `2750` | Backup data root (SGID) |
| `$BACKUP_PATH/<vm>/` | `root:backup` | `2750` | Per-VM backup dirs (SGID inherited) |
| `$BACKUP_PATH/<vm>/config/` | `root:backup` | `2750` | VM libvirt XML snapshots |
| `$BACKUP_PATH/<vm>/<period>/.archives/chain-*/` | `root:backup` | `2750` | Archived chain dirs (SGID inherited) |
| `$BACKUP_PATH/<vm>/tpm-state/` | `root:root` | `750` | TPM state root (SGID stripped) |
| `$BACKUP_PATH/<vm>/tpm-state/tpm2/` | `root:root` | `600` | TPM private keys |
| `$BACKUP_PATH/<vm>/tpm-state/BACKUP_METADATA.txt` | `root:root` | `640` | TPM backup metadata |
| `$BACKUP_PATH/<vm>/tpm-state/bitlocker-recovery-keys.txt` | `root:root` | `600` | BitLocker recovery keys |
| `$BACKUP_PATH/_state/` | `root:backup` | `2750` | State directory root |
| `$BACKUP_PATH/_state/backups/` | `root:backup` | `2750` | Backup state files |
| `$BACKUP_PATH/_state/locks/` | `root:backup` | `2750` | Per-VM lock files |
| `$BACKUP_PATH/_state/email/` | `root:backup` | `2750` | Email debug output |

### TPM & BitLocker Key Security

TPM state files and BitLocker recovery keys contain sensitive cryptographic material and receive special handling that **overrides** the SGID permission model:

- **TPM state directories** (`tpm-state/`): After creation, SGID is explicitly stripped with `chmod g-s` so the directory does not propagate `backup` group ownership. Contents remain `root:root`.
- **TPM private keys** (`tpm-state/tpm2/`): Backed up via `sudo cp` from swtpm directories (`tss:tss` owned). After copy, files remain `root:root 600` — the `set_backup_permissions --recursive` call on the parent VM dir explicitly **excludes** `tpm-state/` via `find -not -path` filters.
- **TPM metadata** (`tpm-state/BACKUP_METADATA.txt`): Written with explicit `chmod 640` — group-readable because it contains only informational text (swtpm version, backup timestamp, recovery instructions), not key material.
- **BitLocker recovery keys**: Written with explicit `chmod 600` and `chown root:root` — these remain root-only even within the backup group-readable tree.

The net result is that a user in the `backup` group can browse the backup tree, read VM configs and logs, but **cannot** read TPM private keys or BitLocker recovery keys.

### Multi-Instance BACKUP_PATH

Each config instance needs its own `BACKUP_PATH`: two instances must not share one. To keep several instances' backups in one location such as `/mnt/backup`, give each instance its own folder under it, such as `/mnt/backup/prod/` and `/mnt/backup/dev/`, and point no instance at `/mnt/backup` itself: every folder directly under a `BACKUP_PATH` is taken for a VM's backup directory. The `.deb` package does **not** create `BACKUP_PATH` — the user creates each folder with `mkdir -p` and vmbackup applies SGID automatically on first run via `ensure_backup_path_sgid()`.

### Config File Protection (conffiles)

The following files are declared as `conffiles` in the `.deb` package. dpkg will **not** overwrite them on upgrade if they have been modified:

- `/opt/vmbackup/config/default/vmbackup.conf`
- `/opt/vmbackup/config/default/vm_overrides.conf`
- `/opt/vmbackup/config/default/email.conf`
- `/opt/vmbackup/config/default/slack.conf`
- `/opt/vmbackup/config/default/exclude_patterns.conf`
- `/opt/vmbackup/config/default/fstrim_exclude.conf`
- `/opt/vmbackup/config/default/replication_cloud.conf`
- `/opt/vmbackup/config/default/replication_local.conf`
- `/etc/apparmor.d/local/abstractions/libvirt-qemu`

User-created config instances (e.g., `config/prod/`) are not managed by dpkg and are never touched during upgrade.

What dpkg does when a packaged conffile has changed depends on whether you modified your copy and on the options the upgrade ran with. It is worth knowing which file to look in afterwards, because new settings and new documentation arrive this way:

- **Unmodified** — replaced silently with the packaged version. No marker file is written.
- **Modified, your version kept** (the interactive default, and what `--force-confold` does without prompting) — the packaged version is written alongside with a .dpkg-dist suffix.
- **Modified, packaged version taken** (answering the prompt that way, or `--force-confnew`, which does not prompt) — your version is preserved with a .dpkg-old suffix.
- **Deleted locally** — dpkg treats the removal as deliberate and does not restore the file, so neither marker appears.

After an upgrade, check /opt/vmbackup/config/default for both .dpkg-dist and .dpkg-old files and compare them against the live file before discarding either: an unattended upgrade reaches either outcome with no prompt at all. The copies under /opt/vmbackup/config/template are not conffiles and are replaced on every upgrade, so they always show the packaged text.

An upgrade from source with `sudo make install` also replaces the template copies, but never overwrites an existing default instance: it prints `Config: /opt/vmbackup/config/default/ already exists, not overwritten`, keeps every file there as it is, and leaves no .dpkg-dist beside them.

When a package upgrade leaves a .dpkg-dist file anywhere under /opt/vmbackup/config, the installer prints a `diff -u <file> <file>.dpkg-dist` command for each one, says that until they are merged, settings missing from your file use this version's built-in defaults and behaviour can differ from the previous version, and gives the changelog's address. It also lists each config instance you created yourself, which dpkg does not manage, and points to the template for the settings a release adds.

### NFS Backup Destinations

When `BACKUP_PATH` is on an NFS mount, be aware of `root_squash` (the NFS default):

| NFS Export Option | Effect on vmbackup |
|---|---|
| `root_squash` (default) | All `chgrp backup` calls silently fail — files owned by `nobody:nogroup` |
| `no_root_squash` | `chgrp backup` works normally — correct `root:backup` ownership |

**If your backup destination is NFS, you must export it with `no_root_squash`** for the security model to function. Example NFS server export:

```
/mnt/backups  10.0.0.0/24(rw,sync,no_subtree_check,no_root_squash)
```

Without `no_root_squash`, vmbackup will still run successfully but all files will be owned by `nobody:nogroup` and the `backup` group access model provides no benefit.

For local replication destinations on NFS, the same applies. See `replication_local.conf` for per-destination notes.

### Security-Sensitive Paths

The following paths within `BACKUP_PATH` are intentionally excluded from the `backup` group ownership model and remain `root:root`:

| Path | Mode | Contents | Reason |
|---|---|---|---|
| `*/tpm-state/tpm2/*` | 600 | TPM private key material (`tpm2-00.permall`) | Encryption keys |
| `*/tpm-state/BACKUP_METADATA.txt` | 640 | TPM backup metadata and recovery instructions | Non-sensitive (group-readable) |

---

## TPM Module Integration

### TPM Backup Flow

```mermaid
flowchart TD
    A["backup_vm() calls<br/>backup_vm_tpm()"] --> B{"Has TPM?<br/>(virsh dumpxml)"}
    B -->|No| C["Return<br/>(non-fatal)"]
    B -->|Yes| D{"TPM_BACKUP_METHOD"}
    D -->|"full (default)"| E["Full copy from<br/>/var/lib/libvirt/swtpm/uuid/"]
    D -->|incremental| F["rsync --delete<br/>against previous copy"]
    D -->|consistent| G["Atomic tar snapshot,<br/>then extract"]
    E --> H["Create tpm-state/<br/>+ BACKUP_METADATA.txt"]
    F --> H
    G --> H
    H --> I["Validate backup"]
    I --> J["BitLocker key extraction<br/>(Windows guests)"]
```

### Files Created

| File | Location | Purpose |
|------|----------|---------|
| `tpm2-*` | `<backup>/tpm-state/` | Raw TPM state files |
| `BACKUP_METADATA.txt` | `<backup>/tpm-state/` | Recovery instructions |
| `.tpm-backup-marker` | `<backup>/` | Restore identification |
| `bitlocker-recovery-keys.txt` | `<backup>/tpm-state/` | BitLocker recovery keys (when present) |

### BitLocker Recovery Key Extraction

When backing up a Windows VM with a virtual TPM, vmbackup automatically extracts BitLocker recovery keys from the running guest via the QEMU guest agent. This ensures recovery keys are available even if the TPM state becomes unusable after restore.

#### Prerequisites

All of the following must be true for extraction to occur:

1. `BITLOCKER_KEY_EXTRACTION=yes` (default)
2. VM is running
3. QEMU guest agent is installed and responsive inside the guest
4. Guest OS is Windows (detected via `guest-get-osinfo`)
5. At least one volume has `Protection Status: Protection On`

If any condition is not met, extraction is silently skipped — it never blocks the backup.

#### How It Works

The extraction uses the QEMU guest agent's `guest-exec` command to run `manage-bde.exe` inside the Windows guest. First, `manage-bde -status` identifies volumes with BitLocker Protection On. For each protected volume, `manage-bde -protectors -get` retrieves the recovery key. All output is written to `tpm-state/bitlocker-recovery-keys.txt` as raw `manage-bde` output (not parsed), preserving protector IDs, backup types, and PCR validation profiles.

Each `guest-exec` call is a three-step async protocol: launch (returns PID), poll until `"exited": true`, and base64-decode the response. The `_guest_exec_capture()` helper encapsulates this with JSON escaping, timeout polling, and error handling.

#### File Permissions & Lifecycle

- **Permissions:** `root:root 600` — only root can read or write
- **Overwritten** on every successful extraction — always reflects the latest backup run
- **Lifecycle** inherits from `tpm-state/` (archived, pruned, and replicated with it)

#### When Recovery Keys Are Needed

After restoring a Windows VM, BitLocker may enter recovery mode if the VM has a new UUID, the TPM state is missing or corrupted, the virtual hardware changed, or BitLocker detects a Secure Boot policy change (PCR 7/11 mismatch). Windows will prompt for the 48-digit Numerical Password from the recovery key file.

#### Configuration

| Variable | Default | Purpose |
|----------|---------|---------|
| `BITLOCKER_KEY_EXTRACTION` | `yes` | Enable/disable BitLocker key extraction |
| `BITLOCKER_EXEC_TIMEOUT` | `30` | Timeout (seconds) for each guest-exec command |

#### Edge Cases

| Scenario | Behavior |
|----------|----------|
| VM shut off | Skipped — guest agent unreachable |
| No QEMU agent installed | Skipped — `guest-get-osinfo` fails |
| Linux guest | Skipped — `os_id != mswindows` |
| BitLocker not configured | Skipped — no volumes with Protection On |
| BitLocker suspended (Protection Off) | Skipped — no file written |
| Multiple encrypted volumes | All protected volumes extracted |
| `manage-bde` fails | Logged as WARN, returns 0 |
| Agent timeout | Respects `BITLOCKER_EXEC_TIMEOUT`, fails gracefully |

---

## SQLite Logging System

### Overview

vmbackup.sh uses **SQLite as the sole logging backend**. This provides:

- Structured relational data for complex queries
- Session-level tracking with unique IDs
- Per-destination replication run records for audit trails
- Faster querying for large backup histories
- **Chain health tracking** for restoration validation
- **Complete exit path coverage** - all backup outcomes logged
- **Event tables** for chain, period, file, retention, and config events
- **Restore-session tracking** — `vmrestore` records every restore to the same catalogue (schema v2.2, `restore_sessions` table); query via `--status --restores`

### Database Location

```
${BACKUP_PATH}/_state/vmbackup.db
```

Each backup instance maintains its own SQLite database.

**Misplaced-database guard (0.6.0):** vmbackup refuses to create the catalogue anywhere other than `_state/` — specifically it will not initialise a database inside an `.archives/` directory or under a period directory. A misconfigured or relocated `BACKUP_PATH` that pointed at a sub-tree could previously spawn a *second* catalogue that diverged silently from the canonical one, so chain state and status reports disagreed depending on where the tool was run. The guard fails loudly rather than creating a divergent database, keeping the single-source-of-truth invariant intact.

### Timestamp Convention

All timestamps stored in the database use **UTC** (`YYYY-MM-DD HH:MM:SS`). Log output uses local time with a timezone suffix.

| Context | Convention | Example |
|---------|------------|--------|
| DB writes (`sqlite_module.sh`) | `date -u '+%Y-%m-%d %H:%M:%S'` | `2026-02-16 08:30:00` |
| DB reads via `date -d` | Append `" UTC"` suffix | `date -d "2026-02-16 08:30:00 UTC" +%s` |
| Session ID | `date +%s` (epoch, always UTC) | `1739692203` |
| Log timestamps (`log_msg`) | `date '+%Y-%m-%d %H:%M:%S %Z'` (local + TZ) | `2026-02-16 19:30:00 AEDT` |
| Rotation `period_id` | `date '+%Y%m%d'` etc. (local, intentional) | `20260216` |

Databases are migrated automatically to the current schema (v2.2) on first write; migrations adjust the schema in place and never rewrite stored timestamp values. Downgrade is not supported.

### Primary-Key (`id`) Semantics

> ⚠️ **`datetime(id,'unixepoch')` is valid only for the `sessions` table.** The `id` column does *not* carry the same meaning in every table. `sessions.id` is a Unix **epoch** (`date +%s`); every other table's `id` is a plain **serial** (`AUTOINCREMENT` / rowid). Running `datetime(id,'unixepoch')` against any non-`sessions` table silently returns `1970-01-01` (a serial such as `42` decodes to the epoch + 42 s), with **no error**. Read time from the dedicated `*_time` / `created_at` / `timestamp` column instead.

| Table | `id` semantics | How assigned | Authoritative time column |
|-------|---------------|--------------|---------------------------|
| `sessions` | **Unix epoch** | `date +%s` (explicit) | `id` (epoch) — but prefer `start_time` (UTC) for display |
| `vm_backups` | serial | `AUTOINCREMENT` | `created_at`; join `sessions.start_time` |
| `replication_runs` | serial | `AUTOINCREMENT` | `start_time` / `end_time` |
| `replication_vms` | serial | `AUTOINCREMENT` | via `run_id` → `replication_runs` |
| `chain_health` | serial | `AUTOINCREMENT` | `first_backup` / `last_backup` (+ `created_at` / `updated_at`) |
| `chain_events` | serial | `AUTOINCREMENT` | `timestamp` |
| `config_events` | serial | `AUTOINCREMENT` | `timestamp` |
| `file_operations` | serial | `AUTOINCREMENT` | `timestamp` |
| `period_events` | serial | `AUTOINCREMENT` | `timestamp` (+ `period_start` / `period_end`) |
| `retention_events` | serial | `AUTOINCREMENT` | `timestamp` |
| `restore_sessions` | serial | rowid via `last_insert_rowid()` | `start_time` (+ `created_at`) |
| `schema_info` | — (key/value) | n/a | `value` where `key='created'` |

**Rule of thumb:** treat `id` as a surrogate key everywhere. Only `sessions` may be time-decoded from `id`, and even there `start_time` is preferred for display. A preventive lint in the development tree fails the dev build if a `datetime(<table>.id,'unixepoch')` is introduced against any serial-id table.

### Module Loading

The SQLite module is loaded automatically by vmbackup.sh if:
1. The `lib/sqlite_module.sh` file exists
2. The `sqlite3` command is available

If sqlite3 is not installed, backup operations continue normally without SQLite logging.

```bash
# Manual module loading (if needed)
source "$SCRIPT_DIR/lib/sqlite_module.sh"
sqlite_init_database
```

The schema and all table definitions live in `lib/sqlite_module.sh` (currently schema v2.2, which added the `restore_sessions` table for vmrestore logging). Use `sqlite3 vmbackup.db ".schema"` to inspect the current schema, or `sqlite_get_schema_version` to check the version.

**`restore_point_id` shape change (0.6.0):** with the per-VM chain-manifest subsystem retired, the `restore_point_id` for newly written rows changes shape from `<vm>:<period>:chain-YYYY-MM-DD-HHMMSS:N` to `<vm>:<period>:chain-YYYY-MM-DD:N`, aligning the identifier with the on-disk archive directory naming. This is operator-visible only in `--status` output; no code parses the identifier, and existing rows are left unchanged.

**`replication_vms` and its `coverage` column (0.6.3):** nothing in this release writes or reads `replication_vms`. Replication runs no longer record per-VM rows (each destination's run is still recorded in `replication_runs`), and retention never consults replication (see [Retention and Replication](#retention-and-replication)); rows written by earlier releases stay as they are. The table keeps its nullable `coverage` column, which 0.6.3 release candidates used, so the catalogue has the same shape for every version that opens it. The column is added in place, without a schema-version change (the schema stays v2.2), whenever vmbackup or vmrestore opens the catalogue with write access and finds it missing: any vmbackup `--run` (a `--dry-run` included), `--replicate-only` or `--prune`, and a vmrestore restore, `--verify` or `--dump`. `vmbackup --status` and vmrestore's `--list` and `--list-restore-points` do not add it, and neither does installing the package. If it cannot be added, the catalogue still opens, an ERROR is logged, and it is retried at the next open.

---

### Query Cookbook

Most of these queries are available directly from the command line via `--status` — see [Status Reports](#status-reports---status). The raw SQL below is useful for custom queries, ad-hoc investigation, or integration with external tools.

All queries target the SQLite database at `$BACKUP_PATH/_state/vmbackup.db`. Set the path once:

```bash
DB="$BACKUP_PATH/_state/vmbackup.db"
```

All queries return tabular data suitable for `sqlite3 -header -column` (human-readable) or `sqlite3 -separator '|'` (pipe-delimited, for shell parsing).

#### Report 1: Dashboard Overview (Today)

Current session status.

```bash
sqlite3 -header -column "$DB" "
SELECT
  date(s.start_time) as date,
  s.instance,
  s.status as session_status,
  s.vms_total,
  s.vms_success,
  s.vms_failed,
  s.vms_skipped,
  s.vms_excluded,
  COALESCE(s.bytes_total,0) as bytes_total
FROM sessions s
WHERE date(s.start_time) = date('now')
ORDER BY s.start_time DESC
LIMIT 5;"
```

**Wrapper function:** `sqlite_query_today_sessions`

#### Report 2: VM Backup History

Per-VM drill-down — last N backup runs with status, size, duration.

```bash
sqlite3 -header -column "$DB" "
SELECT s.start_time, vb.backup_type, vb.status,
       vb.bytes_written, vb.duration_sec, vb.restore_points
FROM vm_backups vb
JOIN sessions s ON vb.session_id = s.id
WHERE vb.vm_name = 'web-server'
ORDER BY s.start_time DESC
LIMIT 20;"
```

**Wrapper function:** `sqlite_query_vm_history "web-server" 20`

#### Report 2a: Restore History

Recent restores logged by `vmrestore` — the same data surfaced by `vmbackup --status --restores`.

```bash
sqlite3 -header -column "$DB" "
SELECT start_time, vm_name, restore_mode, status,
       exit_code, dry_run, duration_sec, target_path
FROM restore_sessions
WHERE start_time >= datetime('now', '-30 days')
ORDER BY start_time DESC
LIMIT 20;"
```

**Wrapper function:** `sqlite_query_recent_restores 30`

#### Report 3: Monthly Summary (per VM)

Aggregated monthly stats.

```bash
sqlite3 -header -column "$DB" "
SELECT
  vm_name,
  COUNT(*) as total_runs,
  SUM(CASE WHEN status='success' THEN 1 ELSE 0 END) as success,
  SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END) as failed,
  SUM(CASE WHEN status='skipped' THEN 1 ELSE 0 END) as skipped,
  SUM(CASE WHEN status='excluded' THEN 1 ELSE 0 END) as excluded,
  COALESCE(SUM(bytes_written),0) as total_bytes,
  MAX(restore_points) as peak_restore_points,
  ROUND(AVG(duration_sec),1) as avg_duration_sec,
  CASE
    WHEN SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END) > 0 THEN 'DEGRADED'
    ELSE 'HEALTHY'
  END as health
FROM vm_backups
WHERE created_at >= '2026-02-01' AND created_at < '2026-03-01'
GROUP BY vm_name
ORDER BY vm_name;"
```

#### Report 4: Recent Failures

VMs with failures in the last N days — ideal for alert panels.

```bash
sqlite3 -header -column "$DB" "
SELECT vm_name, COUNT(*) as failures,
       MAX(s.start_time) as last_failure,
       GROUP_CONCAT(DISTINCT COALESCE(vb.error_code,'unknown')) as error_types
FROM vm_backups vb
JOIN sessions s ON vb.session_id = s.id
WHERE vb.status = 'failed'
  AND s.start_time >= date('now', '-7 days')
GROUP BY vm_name
ORDER BY failures DESC;"
```

**Wrapper function:** `sqlite_query_recent_failures 7`

#### Report 5: Date Range Statistics

Aggregated stats for any period — good for weekly/monthly dashboards.

```bash
sqlite3 -header -column "$DB" "
SELECT
  COUNT(DISTINCT s.id) as sessions,
  SUM(CASE WHEN vb.status='success' THEN 1 ELSE 0 END) as successful,
  SUM(CASE WHEN vb.status='failed' THEN 1 ELSE 0 END) as failed,
  SUM(vb.bytes_written) as total_bytes,
  ROUND(AVG(vb.duration_sec),1) as avg_duration_sec
FROM vm_backups vb
JOIN sessions s ON vb.session_id = s.id
WHERE date(s.start_time) BETWEEN '2026-02-01' AND '2026-02-28';"
```

#### Report 6: Replication Status

Current session replication results — one row per endpoint.

```bash
sqlite3 -header -column "$DB" "
SELECT rr.endpoint_name, rr.endpoint_type, rr.transport,
       rr.status, rr.bytes_transferred, rr.files_transferred,
       rr.duration_sec
FROM replication_runs rr
JOIN sessions s ON rr.session_id = s.id
WHERE date(s.start_time) = date('now')
ORDER BY rr.endpoint_type, rr.endpoint_name;"
```

**Wrapper function:** `sqlite_query_today_replications`

#### Report 7: Chain Health

Restorable chains per VM — critical for restoration planning.

```bash
sqlite3 -header -column "$DB" "
SELECT vm_name, period_id, chain_status, total_checkpoints,
       restorable_count, chain_location, last_backup
FROM chain_health
WHERE chain_status IN ('active','archived')
ORDER BY vm_name, period_id;"
```

**Wrapper function:** `sqlite_get_restorable_chains "web-server"`

#### Report 8: Storage Trends (Daily Totals)

Per-day storage written.

```bash
sqlite3 -header -column "$DB" "
SELECT date(s.start_time) as day,
       COUNT(*) as backups,
       SUM(vb.bytes_written) as bytes_written,
       ROUND(AVG(vb.duration_sec),1) as avg_sec
FROM vm_backups vb
JOIN sessions s ON vb.session_id = s.id
WHERE s.start_time >= date('now','-30 days')
GROUP BY day
ORDER BY day;"
```

#### Report 9: Retention Activity

Cleanup events — what was deleted and why.

```bash
sqlite3 -header -column "$DB" "
SELECT timestamp, vm_name, action, target_type,
       target_path, freed_bytes, triggered_by
FROM retention_events
WHERE timestamp >= date('now','-7 days')
ORDER BY timestamp DESC;"
```

#### Report 10: Last Successful Backup per VM

Quick health check — shows the last successful backup for every VM.

```bash
sqlite3 -header -column "$DB" "
SELECT vb.vm_name,
       MAX(s.start_time) as last_success,
       vb.backup_type,
       vb.bytes_written
FROM vm_backups vb
JOIN sessions s ON vb.session_id = s.id
WHERE vb.status = 'success'
GROUP BY vb.vm_name
ORDER BY last_success DESC;"
```

#### Report 11: Which Machine Did a Chain Come From?

The machine each of a VM's chains was backed up from — useful after a VM was deleted and recreated under the same name (see [Machine Identity Columns](#machine-identity-columns-063)). `archived` rows are the `chain_archived` records; the ones a backup wrote when it archived a chain carry the machine read from that chain's own files. `period …` rows are each period's `chain_health` row, with the machine of the chain it describes. `unknown` is NULL: a row written before 0.6.3, a `chain_archived` row written by the period-boundary archive (`archive_trigger` `period_rotation`), or a chain whose machine could not be told. Needs the 0.6.3 columns; on a catalogue without them it fails with `no such column: vm_uuid`.

```bash
sqlite3 -header -column "$DB" "
SELECT 'archived' AS row_kind, period_id, chain_location,
       COALESCE(vm_uuid, 'unknown') AS machine_uuid,
       timestamp AS recorded_utc
FROM chain_events
WHERE vm_name = 'web-server' AND event_type = 'chain_archived'
UNION ALL
SELECT 'period ' || chain_status, period_id, chain_location,
       COALESCE(vm_uuid, 'unknown'), updated_at
FROM chain_health
WHERE vm_name = 'web-server'
ORDER BY recorded_utc;"
```

`vm_backups.backup_path` is a period folder that successive chains share, so it cannot answer this question.

---

## Session Summary & Tracking

### VM Categories

The session summary accurately tracks VMs in four categories:

| Category | Symbol | Meaning |
|----------|--------|---------|
| **Backed Up** | ✓ | VM was actually backed up |
| **Excluded** | ○ | VM excluded by policy (never) or pattern |
| **Skipped** | ◇ | Offline VM with unchanged disks, or a VM whose backup was skipped because a backup/restore of it was already in progress (lock held; reported once, not counted as failed) |
| **Failed** | ✗ | Backup attempt failed |

### Return Codes

| Code | Meaning |
|------|---------|
| `0` | Backup completed successfully (or skip: offline unchanged / already in progress) |
| `1` | Backup failed with error |
| `2` | VM excluded by policy (`BACKUP_RC_EXCLUDED` — the only named constant) |

### Session Summary Format

```
╔══════════════════════════════════════════════════════════════════════════════════════════════════════════╗
║                                  VM BACKUP SESSION SUMMARY                                              ║
╠══════════════════════════════════════════════════════════════════════════════════════════════════════════╣
║  Total VMs: 10
║
║  ✓ Backed Up: 3  (daily: 0, weekly: 0, monthly: 3, accumulate: 0)
║  ○ Excluded:  5  (policy=never or pattern match)
║  ◇ Skipped:   2  (offline/unchanged)
║  ✗ Failed:    0
╠══════════════════════════════════════════════════════════════════════════════════════════════════════════╣
║  VM NAME               │ STATUS   │ TYPE  │ POLICY    │ DURATION │ CHKPTS │ SIZE        │ ERROR
╠══════════════════════════════════════════════════════════════════════════════════════════════════════════╣
║  web-server            │ SUCCESS  │ auto  │ monthly   │ 00:05:12 │ 6      │ 1.2GiB      │
║  database              │ SUCCESS  │ auto  │ daily     │ 00:12:34 │ 15     │ 4.5GiB      │
║  dev-vm                │ SUCCESS  │ full  │ monthly   │ 00:23:45 │ 1      │ 8.9GiB      │
║  template-win11        │ EXCLUDED │ n/a   │ never     │ 00:00:00 │ 0      │ N/A         │
║  offline-vm            │ SKIPPED  │ n/a   │ monthly   │ 00:00:00 │ 3      │ N/A         │
╚══════════════════════════════════════════════════════════════════════════════════════════════════════════╝
```

Under `--dry-run` the summary's local and cloud replication lines read `Not run (dry run)`; a kind that is not configured still reads `Not configured`.

### Replicate-Only Summary

When running in `--replicate-only` mode, the session summary uses a simplified format with no VM table. Under `--dry-run` its replication lines read `Not run (dry run)`, as in the full summary:

```
╔═══════════════════════════════════════════════════╗
║         REPLICATION-ONLY SESSION SUMMARY          ║
╠═══════════════════════════════════════════════════╣
║  Mode:    replicate-only (both)
║  Host:    my-host
║  Config:  default
║  Duration: 3m 22s
║
║  Local Replication:  OK (2 destinations)
║  Cloud Replication:  FAILED (1 destination)
║
║  Status:  FAILED
╚═══════════════════════════════════════════════════╝
```

---

## Email Reporting System

### Overview

The email report module (`email_report_module.sh`) generates plaintext reports and sends them via `msmtp`. It sources backup, replication and chain data **primarily from the SQLite database** using session-scoped queries, supplemented by direct filesystem reads for storage figures (`df`/`du`) and the session-filtered log attachment.

**Data sources:**

| Data | Source | Function |
|------|--------|----------|
| VM backup details | SQLite `vm_backups` table | `sqlite_query_session_vm_backups()` |
| Subject line counts | SQLite `sessions` table | `sqlite_query_session_summary()` |
| Subject line counts, run that did not finish | SQLite `vm_backups` table (the session's per-VM records) | `sqlite_query_session_vm_counts()` |
| Subject line `INCOMPLETE` ending | SQLite `replication_runs` table (the session's local and cloud records) | `sqlite_query_session_replication()` |
| How a run that did not finish ended | The run itself: the signal or exit status that ended it (not SQLite) | `build_unfinished_statement()` |
| Replication details | SQLite `replication_runs` table | `sqlite_query_session_replication()` |
| Chain health | SQLite `chain_health` table | `sqlite_chain_health_summary()` |
| Storage info | Filesystem (`df`/`du`) | Direct |
| Log attachment | `vmbackup.log` (session-filtered) | `get_todays_log()` |
| VMs not in libvirt | The session's stranded-directory check, and what the session's reclaim recorded doing with each directory it took up, held in memory (not SQLite) | `build_stranded_dirs_section()` |

### Email Format

**Subject Line** (shown with the shipped `EMAIL_SUBJECT_PREFIX="[VM Backup]"`; another value takes the place of `[VM Backup]`, and with the setting empty the subject starts `VM Backup`):
- Success: `[VM Backup] - 3 backed up, 5 excluded - OK`
- Success, but a local copy or the cloud upload did not succeed: `[VM Backup] - 3 backed up, 5 excluded - INCOMPLETE`
- Failure: `[VM Backup] - 3 backed up, 5 excluded, 1 FAILED`
- Run that did not finish: `[VM Backup] - 3 backed up, 5 excluded - DID NOT FINISH`, or `[VM Backup] - 3 backed up, 5 excluded, 1 FAILED - DID NOT FINISH` when a VM had failed

The `INCOMPLETE` form is used when no VM failed but a local copy of the session failed or was cancelled, or its cloud upload failed, was cancelled or was skipped; a destination that is switched off does not count. The subject does not say which; the body's `--- LOCAL REPLICATION ---` and `--- CLOUD REPLICATION ---` sections show it.

The `DID NOT FINISH` form is used when the run was stopped (SIGTERM), was interrupted (SIGINT, for example Ctrl-C), or ended early with an error; it never says OK. Its counts are the VMs the run had backed up, excluded and failed when it ended, taken from the session's per-VM records.

A `--prune` run has a subject of its own, built like the replicate-only one (see [Replicate-Only Email Format](#replicate-only-email-format)): `[VM Backup] Prune — hostname — FAILED` when it ended with errors, `[VM Backup] Prune — hostname — DID NOT FINISH` when it was stopped or interrupted. A prune that succeeds sends no report.

**Body Structure** (a sample; sections with nothing to show are left out, and replication that is not configured reads `Disabled`):
```
VM Backup Report
--------------------
Host: <hostname>
Date: YYYY-MM-DD
Started: YYYY-MM-DD HH:MM:SS <TZ>
Finished: YYYY-MM-DD HH:MM:SS <TZ>
Duration: 47m 05s

--- SUMMARY ---
VMs: 10 total
  ✓ 3 success, ◇ 2 skipped
  ✗ 0 failed, ○ 5 excluded
Written: 12.4 GiB
Local: 1/1 destinations, 12.4 GiB in 3m 10s
Cloud: 1/1 destinations, 12.4 GiB (42 files) in 21m 40s

--- BACKUP DETAILS (5 VMs) ---

--- <vm-name> ---
  ✓ SUCCESS, running, Incremental
  Agent, 4m 12s
  Written: 2.1 GiB
  Chain: 48.0 GiB, Total: 96.3 GiB
  Restore Points: 6
  auto +2.1GiB to checkpoint 6, agent-assisted
...

--- CHAIN HEALTH ---
✓ All 5 chains healthy
✓ <vm-name>: 1 active, 2 archived, 6 restore points
...

--- STORAGE (/mnt/backup/vms/) ---
Used: 1.2 TiB
Free: 2.3 TiB (64% free)

--- LOCAL REPLICATION ---
✓ <destination> (local): 12.4 GiB in 3m 10s

--- CLOUD REPLICATION ---
✓ <destination> (sharepoint): 12.4 GiB (42 files) in 21m 40s

--- EXCLUDED VMs (5) ---
• <vm>  • <vm>  • <vm>  • <vm>
• <vm>

Log: vmbackup-YYYY-MM-DD.txt
```

**A run that did not finish.** When a run was stopped, was interrupted, or ended early with an error, its report carries one statement directly above the summary, its first section (headed `--- SUMMARY ---`), saying that the run did not finish and how it ended:

- `This run did not finish: it was stopped (SIGTERM) - a service stop, the service time limit or a shutdown.`
- `This run did not finish: it was interrupted (SIGINT, for example Ctrl-C).`
- `This run did not finish: it ended early with an error (exit status 4: storage).` — the exit status and its kind: `error`, `config`, `lock`, `storage`, `VM`, `tool`, `usage` or `dependency` for statuses 1 to 8 (see [Exit Codes](#exit-codes)), and the status alone for any other.

A stop that arrives after the run has recorded its final result — while its report is being built or sent — gives the report of a finished run, which agrees with the catalogue. A run that fails before it registers itself in the catalogue — another run in progress, a missing dependency, no configuration — sends no report.

In such a report a replication kind that is switched on for the instance, with at least one destination switched on, and has no result recorded for the session reads `Not completed in this session` where it otherwise reads `Disabled`. A `--vm` run does not replicate, so its report keeps `Disabled`.

**VMs not in libvirt.** When that session's check reported any backup directory whose VM is not in libvirt, the body ends with a `--- VMs NOT IN LIBVIRT (<N>) ---` section, one line per directory, mirroring its log line; for a directory the session's reclaim took up, in a run without `RETENTION_ORPHAN_DRY_RUN=true`, the line says instead what the reclaim did with it: removed, not cleaned up, kept, or partly removed and kept, with the reasons the log gives. When the check could not use its libvirt listing, the body ends with a `--- VMs NOT IN LIBVIRT (not checked) ---` section whose one line says the backup directories were not checked against libvirt in that session, and why. Otherwise the body has no such section. See [Backup Directories Whose VM Is Not in libvirt](#backup-directories-whose-vm-is-not-in-libvirt).

### Configuration

| Variable | Description |
|----------|-------------|
| `EMAIL_RECIPIENT` | Destination email address |
| `EMAIL_SENDER` | From address |
| `EMAIL_HOSTNAME` | Host identifier in reports |

### Replicate-Only Email Format

When running in `--replicate-only` mode, the email report uses a different subject and simplified body:

**Subject Line** (shown with the shipped `EMAIL_SUBJECT_PREFIX="[VM Backup]"` and a space in front; with the setting empty the subject starts at `Replication Only`):
- Success: `[VM Backup] Replication Only — hostname — OK`
- Failure: `[VM Backup] Replication Only — hostname — FAILED`
- Run that did not finish: `[VM Backup] Replication Only — hostname — DID NOT FINISH`

**Body:** A `Replication-Only Report` header (host, date, start, finish, duration), the line "No backups were performed — this was a replication-only session.", then the `--- STORAGE (<path>) ---`, `--- LOCAL REPLICATION ---` and `--- CLOUD REPLICATION ---` sections and the log file name. No VM backup details.

For a run that did not finish (stopped, interrupted, or ended early with an error), the statement of how it ended (see [Email Format](#email-format)) follows that line, above the `--- STORAGE (<path>) ---` section. A replication kind that is switched on for the instance and has no result recorded for the session then reads `Not completed in this session` where it otherwise reads `Not configured` — a kind the run was not asked to replicate included, as with `--replicate-only local`.

---

## Slack Notifications

### Overview

vmbackup can post a short session summary to a Slack channel after each run, in addition to (or instead of) the email report. The Slack notification module (`slack_notification_module.sh`) mirrors the call sites of the email report module, so email and Slack are fully independent — either, both, or neither can be enabled. Disabled by default; the only transport dependency is `curl` — install it if not present, as the vmbackup package does not pull it in.

The message is a single colour-coded attachment — green for success, amber for partial, red for failed — with the host and status in the title, a one-line VM count summary (ok / failed / skipped / excluded), and a footer with total size, duration, and config instance. Session totals are pulled from the SQLite catalogue when available; if the catalogue cannot be queried, the notification is still sent with zeroed counts.

### Setup

**Prerequisites:** a [Slack incoming webhook](https://api.slack.com/messaging/webhooks) for the target channel.

```bash
sudo nano /opt/vmbackup/config/default/slack.conf
```

1. Set `SLACK_ENABLED="yes"`
2. Paste the webhook URL into `SLACK_WEBHOOK_URL`

### Configuration

| Setting | Default | Description |
|---------|---------|-------------|
| `SLACK_ENABLED` | `no` | Master switch |
| `SLACK_WEBHOOK_URL` | *(required)* | Slack incoming-webhook URL |
| `SLACK_HOSTNAME` | short hostname | Hostname shown in the message title |
| `SLACK_TITLE_PREFIX` | `[vmbackup]` | Title prefix |
| `SLACK_ON_SUCCESS` | `yes` | Post on successful sessions |
| `SLACK_ON_FAILURE` | `yes` | Post on failed / partial sessions, and for a run that did not finish (stopped, interrupted, or ended early with an error) |
| `SLACK_TIMEOUT` | `10` | `curl --max-time` for the webhook POST (seconds) |

### Conditional Posting

`SLACK_ON_SUCCESS` and `SLACK_ON_FAILURE` filter which session outcomes are posted. Successful sessions are gated by `SLACK_ON_SUCCESS`; partial, failed, and unknown outcomes are gated by `SLACK_ON_FAILURE`. Set `SLACK_ON_SUCCESS="no"` to hear from vmbackup only about those outcomes, which include a run that did not finish (posted as `FAILED`). A local copy or cloud upload that fails or is cancelled does not by itself make a backup run a failure: with no VM failure the session is a successful one, and `SLACK_ON_SUCCESS="no"` holds its notification back.

### Failure Behaviour (Fails Soft)

Slack notification problems never affect the backup itself:

- A missing or unreadable `slack.conf` disables the module for the run.
- `SLACK_ENABLED="yes"` without a `SLACK_WEBHOOK_URL` logs an error and disables the module.
- A webhook POST that times out or returns a non-2xx HTTP status is logged as an error — the session result is unchanged.

### Notification Points

A notification is posted at the same points where an email report would be sent: after a backup session, after a replicate-only session, after a pre-flight abort (unwritable destination, missing scratch dir, low disk space), and when a run is stopped (SIGTERM) or interrupted (SIGINT).

The notification for a run that did not finish — stopped (SIGTERM), interrupted (SIGINT, for example Ctrl-C), or ended early with an error — is posted as `FAILED`, so `SLACK_ON_FAILURE` governs it, and shows the VM counts the run had reached when it ended: the same counts as the email, read from the session's per-VM records. The Slack message does not itself say how the run ended; the email report does (see [Email Format](#email-format)).

---

## Interrupt Recovery

### Interrupt Causes

| Cause | Detection | Recovery |
|-------|-----------|----------|
| systemd timeout | SIGTERM | Next run cleans up |
| User kill (Ctrl+C) | SIGINT | Next run cleans up |
| OOM killer | Process death | Next run cleans up |
| System reboot | No signal | Next run cleans up |

Where email is enabled, the report of a run stopped by SIGTERM or interrupted by SIGINT says that the run did not finish and which of the two ended it, with the VM counts it had reached (see [Email Format](#email-format)); the Slack notification shows the same counts (see [Notification Points](#notification-points)).

### What Gets Left Behind

- Stale lock files (`vmbackup-<vm>.lock`)
- Orphaned QEMU checkpoints
- Partial `.data` files
- Orphaned metadata (`*.copy.qcow.json`)

### Interrupt Guard (`_BACKUP_IN_PROGRESS`)

SIGINT/SIGTERM during fstrim or VSS pauses previously triggered the interrupt handler, which would falsely mark the backup chain as broken even though no backup was in progress. A `_BACKUP_IN_PROGRESS` flag now guards against this:

- Set to `"true"` when `perform_backup()` begins
- Reset to `"false"` when `perform_backup()` completes
- `_log_interrupted_chain()` only marks the chain broken when `_BACKUP_IN_PROGRESS` is `"true"`

### Paused VMs on Interrupt

VMs without a QEMU agent are paused before backup and resumed after. If the process is interrupted between pause and resume, the VM remains paused. This applies to all interrupt types (SIGTERM, SIGINT, SIGKILL, OOM, reboot). The VM must be resumed manually with `virsh resume <vm>`.

### Automatic Recovery

On next run:
1. `cleanup_system_checkpoints_and_locks()` - Sweeps per-VM lock files older than 12 hours and removes those whose holding process is dead. A lock held by a live vmbackup, vmrestore, or virtnbdbackup process is always kept. Checkpoint cleanup at session level is deliberately a no-op — orphaned checkpoints are assessed per VM by `validate_backup_state()` inside `backup_vm()` and remediated by `prepare_backup_directory()`, after the backup directory exists.
2. `validate_backup_state()` - Detect incomplete state
3. `prepare_backup_directory()` - Clean partial files
4. Proceed with FULL backup

---

## File Inventory

All paths below are relative to `$BACKUP_PATH/` (instance-specific backup directory).

### Backup Files

| File | Location | Purpose |
|------|----------|---------|
| `vda.full.data` | `<vm>/<period>/` | Full backup image |
| `vda.copy.data` | `<vm>/<period>/` | Offline copy backup |
| `vda.inc.virtnbdbackup.N.data` | `<vm>/<period>/` | Incremental N |
| `<vm>.cpt` | `<vm>/<period>/` | Checkpoint list (JSON) |
| `virtnbdbackup.N.xml` | `<vm>/<period>/checkpoints/` | Checkpoint metadata |
| `<vm>_config_<period>_FIRST.xml`, `<vm>_config_<timestamp>.xml` | `<vm>/<period>/config/` | The VM's libvirt definition: the first copy exported in a period of the VM's own rotation policy, and after it only a copy that differs from that first one |

`accumulate`-policy VMs have no period level — their files sit directly under `<vm>/`.

### State Files

| File | Location | Purpose |
|------|----------|---------|
| `.agent-status` | `<vm>/<period>/` (`<vm>/` for `accumulate`) | Cached agent availability |
| `.full-backup-month` | `<vm>/<period>/` (`<vm>/` for `accumulate`) | Period id of the folder's current chain — despite the name, not a month but the id of the VM's rotation-policy period (`YYYYMMDD`, `YYYY-Www`, `YYYYMM` or `accumulate`). A backup that finds it missing, or naming another period, is a full one, apart from the exception for a VM with its own rotation policy described under [Period ID Generation](#period-id-generation) |
| `vmbackup.db` | `_state/` | SQLite logging database |
| `.last_rotation` | `_state/` | Daily log-rotation sentinel (gates `cleanup_old_logs()` to once per day) |
| `cloud_replication_state.txt` | `_state/` | Cloud replication tracking (invalidated at session start, regenerated when cloud replication runs) |
| `local_replication_state.txt` | `_state/` | Local replication tracking (invalidated at session start, regenerated when local replication runs) |
| `vmbackup-<vm>.lock` | `_state/locks/` | Per-VM lock file |

### Log Files

vmbackup creates extensive logs across several directories. Per-VM and replication logs are automatically cleaned up by `cleanup_old_logs()` after `LOG_KEEP_DAYS` (default 30). The central `vmbackup.log` and `vmprune.log` files are rotated when they exceed `LOG_MAX_BYTES` (default 50 MiB) — the oversized file is renamed to `<name>.<epoch>` and a fresh empty file is created. Rotated files then age out via the same `LOG_KEEP_DAYS` rule.

#### Main Session Log

| File | Location | Purpose | Accumulation |
|------|----------|---------|--------------|
| `vmbackup.log` | `_state/logs/` | Main session log (appended each run) | Rotated at `LOG_MAX_BYTES`; rotated files aged out via `LOG_KEEP_DAYS` |
| `vmbackup.log.<epoch>` | `_state/logs/` | Previously-rotated session log | Deleted after `LOG_KEEP_DAYS` |

#### Per-VM Backup Logs

virtnbdbackup output is captured per-VM per-backup:

| Pattern | Location | Purpose |
|---------|----------|---------|
| `backup_<vm>_<epoch>.log` | `_state/logs/` | virtnbdbackup stdout/stderr for each backup |

**Example:** `backup_my-vm_1739030406.log` — log from backup run at Unix epoch 1739030406.

#### Replication Logs

Each replication operation creates a timestamped log:

| Pattern | Location | Purpose |
|---------|----------|---------|
| `<endpoint>_<date>_<time>.log` | `_state/replication_logs/cloud/` | Cloud endpoint replication logs |
| `<transport>_<date>_<time>.log` | `_state/replication_logs/local/` | Local transport logs |

**Examples:**
- `cloudprovider_20260212_020134.log` — Cloud upload log
- `local_20260212_020134.log` — Local rsync log

#### Email Debug Logs

Debug output from email report generation:

| Pattern | Location | Purpose |
|---------|----------|---------|
| `email-<date>_<HHMMSS>.txt` | `_state/email/` | Debug copy of each generated email report |

### State Backups

Daily state snapshots provide disaster recovery for the `_state/` directory:

| Pattern | Location | Purpose | Rotation |
|---------|----------|---------|----------|
| `state-<YYYYMMDD>.tar.gz` | `_state/backups/` | Daily snapshot of critical state files | `STATE_BACKUP_KEEP_DAYS` (default: 90) |

**Contents of state backups:**
- `vmbackup.db` — SQLite database (captured as a consistent snapshot where possible; if the snapshot cannot be taken, the live file is copied raw with a warning)
- `.last_rotation` — Daily log-rotation sentinel
- `cloud_replication_state.txt` — Cloud tracking
- `local_replication_state.txt` — Local tracking
- `logs/` — All log files (vmbackup.log + per-VM logs)
- `replication_logs/` — Cloud and local replication logs
- `email/` — Email debug logs

**Exclusions:** the `backups/` directory, the `locks/` directory, and `*.lock` files are excluded from the archive.

**Cleanup:** State backups older than `STATE_BACKUP_KEEP_DAYS` are automatically purged.

### Log Retention & Cleanup

Log files are automatically cleaned up after being captured in state backups:

| Setting | Default | Purpose |
|---------|---------|--------|
| `STATE_BACKUP_KEEP_DAYS` | 90 | Days to keep state-*.tar.gz archives |
| `LOG_KEEP_DAYS` | 30 | Days to keep live log files |
| `LOG_MAX_BYTES` | 52428800 (50 MiB) | Size cap for central `vmbackup.log` / `vmprune.log` before rotation |

**Cleanup behavior (`cleanup_old_logs()`):**
1. Invoked once per calendar day at session start (gated by `${STATE_DIR}/.last_rotation` sentinel)
2. Size-based pre-rotation: if `vmbackup.log` or `vmprune.log` exceeds `LOG_MAX_BYTES`, the file is renamed to `<name>.<epoch>` and a fresh empty file is created (root:backup, mode 0640)
3. Daily state backup created (captures all current logs)
4. Old state archives deleted (> `STATE_BACKUP_KEEP_DAYS`)
5. Old log files deleted (> `LOG_KEEP_DAYS`) — includes per-VM logs, replication logs, email debug logs, and rotated `vmbackup.log.<epoch>` / `vmprune.log.<epoch>` files

| Directory | Contents | Rotation |
|-----------|----------|----------|
| `_state/logs/` | vmbackup.log + vmprune.log + per-VM logs | `LOG_MAX_BYTES` (central, size-based) + `LOG_KEEP_DAYS` (per-VM + rotated central) |
| `_state/replication_logs/cloud/` | Cloud endpoint logs | `LOG_KEEP_DAYS` |
| `_state/replication_logs/local/` | Local transport logs | `LOG_KEEP_DAYS` |
| `_state/email/` | Email debug files | `LOG_KEEP_DAYS` |
| `_state/backups/` | State backup archives | `STATE_BACKUP_KEEP_DAYS` |

> **Note:** Central `vmbackup.log` and `vmprune.log` are held open by the running session via append-redirect. When rotation triggers, the running session continues writing to the renamed `.epoch` file; the next session opens the fresh empty file. This is race-free by construction (no `copytruncate` window).

---

## Replication Architecture

### Overview

Replication runs after backup completes, copying backups to secondary storage. Two replication systems operate independently:

- **Local Replication**: rsync to any locally accessible path (local disk, NFS, virtiofs, pre-mounted CIFS, or any mounted filesystem)
- **Cloud Replication**: rclone to cloud storage (ships with SharePoint; extensible to any rclone-supported backend)

Both systems use a pluggable transport architecture. New endpoints can be added by implementing the corresponding transport contract — see [Transport Function Contract](#transport-function-contract) for local transports and [Cloud Transport Metrics Contract](#cloud-transport-metrics-contract) for cloud transports.

### What Is Replicated

Replication copies the backup data itself — every VM's period directories, chains and archived chains — plus a **consistent point-in-time snapshot of the catalogue**. It deliberately does **not** copy the live `_state/` working files.

| Path | Replicated | Why |
|------|-----------|-----|
| `<vm>/<period>/…` (chains, archives) | **Yes** | This is the backup data; it is what a restore reads. |
| `_state/backups/state-*.tar.gz` | **Yes** | Completed, internally-consistent catalogue snapshots, written once and never mutated. |
| `_state/vmbackup.db` (+ `-wal`, `-shm`) | No | The live SQLite catalogue, open and being written for the whole session. |
| `_state/logs/`, `_state/.last_rotation`, `_state/vmbackup.pid` | No | Live working files that change while the session runs. |

**Why the live catalogue is excluded (0.6.2).** Replication runs while a backup session is still open, so the live catalogue and its logs are being written *as the copy is made*. Copying them produced two problems: the post-upload verification compared a file that had changed since it was sent and reported a spurious `[WARN] Found differences` on every run, and the copy that landed in the replica could be a torn, internally inconsistent database. Replicating only the completed `state-*.tar.gz` snapshots removes both: the verification is comparing files that cannot change mid-flight, and the replica's catalogue copy is always consistent.

For the local (rsync) transport the size-based verification subtracts `_state/` from both sides, so an excluded directory can no longer make source and destination sizes disagree.

> **This does not weaken disaster recovery.** `vmrestore` reconstructs from the backup tree itself and falls back to walking the disk when no catalogue is present — the catalogue is an observability layer, not a restore dependency. A replica therefore holds everything a restore needs, plus a consistent catalogue snapshot to rebuild reporting history from.
>
> Note that an exclusion stops files being *sent*; it does not delete files a previous release already placed in the replica. After upgrading, a replica may still hold stale `_state/` files frozen at the last pre-0.6.2 run. They are inert, and can be removed at the destination whenever convenient.

### Replication Order (vmbackup.conf)

The `REPLICATION_ORDER` setting in `vmbackup.conf` controls execution:

| Value | Behavior | Use Case |
|-------|----------|----------|
| `simultaneous` | Run local and cloud in parallel | Fastest, default |
| `local_first` | Complete local before starting cloud | Ensure local copy first |
| `cloud_first` | Complete cloud before starting local | Rare, offsite priority |

```bash
# In vmbackup.conf
REPLICATION_ORDER="simultaneous"
```

> **Note:** The old `CLOUD_REPLICATION_WAIT_FOR_LOCAL` in replication_cloud.conf is **deprecated**. Use `REPLICATION_ORDER` in vmbackup.conf instead.

### Local Replication (replication_local_module.sh)

Syncs backups to secondary local/NAS storage via rsync.

**Configuration:** `config/<instance>/replication_local.conf`

**Key Settings:**

| Setting | Values | Description |
|---------|--------|-------------|
| `REPLICATION_ENABLED` | yes/no | Master enable |
| `REPLICATION_ON_FAILURE` | continue/abort | Error handling |
| `REPLICATION_SPACE_CHECK` | skip/warn/disabled | Pre-replication space check |
| `REPLICATION_MIN_FREE_PERCENT` | 0-100 | Minimum free space threshold |
| `DEST_N_TRANSPORT` | local (others pluggable) | Transport driver for destination N. Currently ships with `local` (rsync to any mounted path). Additional transports can be added — see [Implementing a New Transport](#implementing-a-new-transport). |
| `DEST_N_SYNC_MODE` | mirror/accumulate | Delete behavior |
| `DEST_N_VERIFY` | none/size/checksum | Post-sync verification |

**Space check behaviour:** For `mirror` mode, the space check calculates the effective delta (source size minus existing destination data) rather than the total source size, since mirror only transfers changes. For `accumulate` mode, the full source size is used.

**Verification behaviour:** With `DEST_N_VERIFY` set to `size` or `checksum`, each sync is re-checked after it completes. A destination whose verification fails is recorded as FAILED for the session. The check fails closed — if the sizes (or the checksum comparison) cannot be established, verification fails rather than silently passing.

**Key Functions:**

| Function | Purpose | Returns |
|----------|---------|---------|
| `load_local_replication_module()` | Load config, discover destinations | Sets REPLICATION_ENABLED |
| `replicate_batch()` | Sync all backups to all destinations | Status per destination |
| `get_replication_summary()` | Format summary for email | Text summary |

### Cloud Replication (replication_cloud_module.sh)

Uploads backups to cloud storage via rclone.

**Configuration:** `config/<instance>/replication_cloud.conf`

**Authentication:** For SharePoint, see [Cloud Authentication (SharePoint)](#cloud-authentication-sharepoint) for setup instructions and the three-layer configurability model (site URL, document library, folder are all independently configurable).

**Global Settings Reference:**

| Setting | Values | Default | Description |
|---------|--------|---------|-------------|
| `CLOUD_REPLICATION_ENABLED` | yes/no | no | Master enable |
| `CLOUD_REPLICATION_SCOPE` | everything/archives-only (any other value fails the destination) | everything | What to upload |
| `CLOUD_REPLICATION_SYNC_MODE` | mirror/accumulate-all (accumulate-valid uploads nothing in this release; see [replication_cloud.conf](#replication_cloudconf--cloud-destinations)) | mirror | Delete behavior |
| `CLOUD_REPLICATION_POST_VERIFY` | none/size/checksum | checksum | Post-upload verification |
| `CLOUD_REPLICATION_ON_FAILURE` | continue/abort | continue | Error handling |
| `CLOUD_REPLICATION_DEFAULT_BWLIMIT` | KB/s | 0 | Bandwidth limit |
| `CLOUD_REPLICATION_DRY_RUN` | yes/no | no | Test mode |

**Per-Destination Overrides:**

| Setting | Purpose |
|---------|---------|
| `CLOUD_DEST_N_ENABLED` | Enable this destination |
| `CLOUD_DEST_N_NAME` | Human-readable name |
| `CLOUD_DEST_N_PROVIDER` | `sharepoint` — selects `cloud_transports/cloud_transport_<provider>.sh`; SharePoint is the only shipped driver (see the driver table below) |
| `CLOUD_DEST_N_REMOTE` | rclone remote name |
| `CLOUD_DEST_N_PATH` | Path within remote |
| `CLOUD_DEST_N_SCOPE` | Override global scope |
| `CLOUD_DEST_N_SYNC_MODE` | Override global sync mode |
| `CLOUD_DEST_N_BWLIMIT` | Destination-specific limit |
| `CLOUD_DEST_N_VERIFY` | Override global verification |
| `CLOUD_DEST_N_MAX_SIZE` | Provider's max file size limit |
| `CLOUD_DEST_N_SECRET_EXPIRY` | Credential expiry date (YYYY-MM-DD) |

**Post-upload verification behaviour:** Verification checks exactly the files the upload sent — same scope, same filters, upload direction only — so scope settings and VM excludes never cause false mismatches. A failed post-upload verification records the destination as FAILED for the session.

**The cloud lock.** With `CLOUD_REPLICATION_USE_LOCKFILE="yes"` (the default) an upload takes `CLOUD_REPLICATION_LOCKFILE`, so that two uploads never run at once. The lock records the run's process number, also when the run's background copy takes it. It keeps a second upload out while that run is alive (`Cloud replication already running`); once the run has ended, a second upload is refused (`Lock file exists but process not found`) while the lock is younger than `CLOUD_REPLICATION_LOCK_TIMEOUT`, and breaks it once it is older. The lock is released on every way out of the upload: at its end, whether it succeeded or failed, when it is cancelled, and on a stop, an interrupt or a hang-up. The run's own exit clean-up runs only in the run's own process, once. In the default order a run can still end while its background copy goes on uploading — on an interrupt that reaches the whole process group, as Ctrl-C at a terminal does, or on a stop, interrupt or hang-up sent to the run's own process alone; when that copy ends, it does not rewrite the run's record or send a report, and once the lock is older than the timeout a second upload can start beside it. The cloud module run on its own, for a pre-seed upload, takes the lock and releases it the same way.

### Transport Drivers (transports/*.sh)

Pluggable drivers for local replication. The replication module loads the appropriate driver based on `DEST_N_TRANSPORT` and calls a standard set of functions. See [Implementing a New Transport](#implementing-a-new-transport) below for the full contract.

> **Current status:** Only `transport_local.sh` is production-ready. The SSH and SMB transport files are scaffolds with the correct function signatures and metrics contract but no implementation — they return `exit 1` if loaded. They exist as starting points for anyone who needs those transports. The local transport covers any destination that appears as a mounted filesystem, which in practice includes NFS, virtiofs, and pre-mounted CIFS/SMB shares.

| Driver | Status | Purpose |
|--------|--------|---------|
| `transport_local.sh` | **Production** | Any mounted filesystem (local disk, NFS, virtiofs, pre-mounted CIFS) |
| `transport_ssh.sh` | **Scaffold** | Remote SSH/rsync (not yet implemented) |
| `transport_smb.sh` | **Scaffold** | SMB/CIFS shares (not yet implemented) |

### Cloud Transport Drivers (cloud_transports/*.sh)

Pluggable drivers for cloud replication. Cloud transports use a different function naming convention (`cloud_transport_<provider>_*`) and metrics contract.

| Driver | Status | Purpose |
|--------|--------|---------|
| `cloud_transport_sharepoint.sh` | **Production** | SharePoint Online via rclone |

### Transport Function Contract

All local transport drivers (`transports/transport_*.sh`) **must** export the following functions. The replication module (`replication_local_module.sh`) calls these by name after sourcing the driver via `_load_transport()`.

#### Required Functions

| Function | Signature | Purpose | Return |
|----------|-----------|---------|--------|
| `transport_init()` | `transport_init <dest_path> <dest_name>` | Verify destination is accessible and writable. Populate space metrics. | `0` = ready, `1` = failed |
| `transport_sync()` | `transport_sync <source_path> <dest_path> <sync_mode> <bwlimit> <dry_run> <dest_name>` | Perform rsync to destination. Must populate all metrics globals on completion. | `0` = success, `1` = failed |
| `transport_verify()` | `transport_verify <source_path> <dest_path> <verify_mode>` | Post-sync verification. `verify_mode` is `none`, `size`, or `checksum`. | `0` = verified, `1` = mismatch |
| `transport_cleanup()` | `transport_cleanup [<dest_path>]` | Cleanup after sync (unmount, close connections, etc.). No-op is acceptable. | `0` always |
| `transport_get_free_space()` | `transport_get_free_space <dest_path>` | Return available bytes at destination (echo to stdout). | Echoes integer bytes, `0` if unknown |

#### Required Globals

Every transport must declare and set these identification globals:

```bash
TRANSPORT_NAME="mytransport"    # Short name matching the filename suffix
TRANSPORT_VERSION="1.0"         # Semver string
```

### Transport Metrics Contract

All local transports **must** set these globals after `transport_sync()` returns, so the replication module can pass them to `sqlite_log_replication_run()` for audit logging.

| Global | Type | Description |
|--------|------|-------------|
| `TRANSPORT_BYTES_TRANSFERRED` | integer | Bytes transferred (`0` if none) |
| `TRANSPORT_SYNC_DURATION` | integer | Elapsed seconds |
| `TRANSPORT_DEST_AVAIL_BYTES` | integer | Free bytes at destination (`0` if unknown) |
| `TRANSPORT_DEST_TOTAL_BYTES` | integer | Total bytes at destination (`0` if unknown) |
| `TRANSPORT_DEST_SPACE_KNOWN` | `0`/`1` | Whether space metrics are reliable |
| `TRANSPORT_THROTTLE_COUNT` | integer | Throttle events during sync (`-1` if not applicable) |
| `TRANSPORT_BWLIMIT_FINAL` | string | Final bandwidth limit after adjustments (`""` if none) |

**Sentinel values:**

| Value | Meaning |
|-------|---------|
| `-1` | Metric is structurally not applicable to this transport type |
| `0` | Applicable but none occurred / not available |
| `""` | No value (string fields) |

**Per-transport defaults to set at initialisation:**

| Transport | `TRANSPORT_THROTTLE_COUNT` | `TRANSPORT_DEST_SPACE_KNOWN` | Rationale |
|-----------|---------------------------|------------------------------|-----------|
| local | `-1` | `1` | rsync doesn't throttle; local `df` is always reliable |
| ssh | `-1` | `0` or `1` | rsync over SSH doesn't throttle; remote `df` may or may not work |
| smb | `-1` | `1` when mounted | rsync doesn't throttle; mounted CIFS has reliable `df` |

### Cloud Transport Metrics Contract

Cloud transports use a separate set of globals prefixed with `CLOUD_TRANSPORT_`:

| Global | Type | Description |
|--------|------|-------------|
| `CLOUD_TRANSPORT_THROTTLE_COUNT` | integer | Throttle events (e.g., HTTP 429 responses) |
| `CLOUD_TRANSPORT_BWLIMIT_FINAL` | string | Final bandwidth limit after adjustments |
| `CLOUD_TRANSPORT_DEST_AVAIL_BYTES` | integer | Free bytes at destination (`0` if unknown) |
| `CLOUD_TRANSPORT_DEST_TOTAL_BYTES` | integer | Total bytes at destination (`0` if unknown) |
| `CLOUD_TRANSPORT_DEST_SPACE_KNOWN` | `0`/`1` | Whether space metrics are reliable |

Cloud transport function names follow the pattern `cloud_transport_<provider>_<action>()` (e.g., `cloud_transport_sharepoint_upload()`). Unlike local transports, cloud drivers are called by the cloud replication module directly by provider-specific function names.

### Implementing a New Transport

To add a new local transport (e.g., SSH):

**1. Create the driver file:**

```bash
# transports/transport_ssh.sh
TRANSPORT_NAME="ssh"
TRANSPORT_VERSION="1.0"
```

**2. Initialise metrics globals** at the top of the file (before any function):

```bash
TRANSPORT_BYTES_TRANSFERRED=0
TRANSPORT_SYNC_DURATION=0
TRANSPORT_DEST_AVAIL_BYTES=0
TRANSPORT_DEST_TOTAL_BYTES=0
TRANSPORT_DEST_SPACE_KNOWN=0
TRANSPORT_THROTTLE_COUNT=-1    # rsync doesn't throttle
TRANSPORT_BWLIMIT_FINAL=""
```

**3. Load shared utilities:**

```bash
source "${SCRIPT_DIR}/lib/transfer_utils.sh"
```

`transfer_utils.sh` provides: `tu_format_bytes()`, `tu_format_progress()`, `tu_get_dir_size()`, `tu_rsync_exit_message()`, `tu_get_replication_log_path()`.

**4. Implement all 5 required functions.** The replication module calls them in this order:

```
transport_init()  →  transport_sync()  →  transport_verify()  →  transport_cleanup()
                                              ↑ only if verify_mode ≠ "none"
```

`transport_get_free_space()` is called independently for space checks.

**5. Use the logging wrappers** from the parent scope (`log_info`, `log_warn`, `log_error`, `log_debug`). Format: `log_info "transport_ssh" "function_name" "message"`.

**6. Set all metrics globals** before returning from `transport_sync()`. The replication module reads them immediately after the call returns.

**7. File naming and loading:** The file must be named `transport_<type>.sh` where `<type>` matches the `DEST_N_TRANSPORT` config value. The replication module loads it via `source "$script_dir/transports/transport_${transport_type}.sh"`.

**8. Permissions:** The Makefile installs transports with `750` (`root:backup`, executable). Add your file to the Makefile `install` target.

---

## Directory Structure Evolution: Three-Month Extrapolation

This section shows how the backup directory structure evolves over three months with multiple policy changes, using a VM named `prod-webserver`.

### Starting Configuration

```bash
BACKUP_PATH="/mnt/backup/vms/"
DEFAULT_ROTATION_POLICY="monthly"
RETENTION_MONTHS=3
```

### February — Monthly Policy

After a month of daily incremental backups, the chain contains a full backup plus ~28 incrementals:

```
/mnt/backup/vms/prod-webserver/
└── 202602/                          ← ACTIVE (monthly: YYYYMM)
    ├── vda.full.data                # 11.4 GiB (checkpoint 0)
    ├── vda.inc.virtnbdbackup.1-27.data  # ~6.5 GiB total
    └── checkpoints/                 # 28 checkpoint files
```

### March 1 — Period Boundary

New month triggers automatic archival of the February chain and a fresh full backup:

```
/mnt/backup/vms/prod-webserver/
├── 202602/.archives/chain-2026-03-01/  # Archived Feb chain (~18 GiB)
└── 202603/                              ← NEW ACTIVE
    └── vda.full.data                   # 12.0 GiB
```

### March 10 — Policy Change: monthly → weekly

A change between `daily`, `weekly` and `monthly` does not archive the current chain, whatever its age. The period directory format changes from `YYYYMM` to `YYYY-Www`, so the new policy's first backup goes into a new period folder: the VM's checkpoints are cleared and a full backup starts a new chain there. The March chain stays as it is in `202603/`, which is now an old-format folder left to [Tier 2 orphan retention](#tier-2-orphaned-policy-retention-age-based):

```
/mnt/backup/vms/prod-webserver/
├── 202602/.archives/chain-2026-03-01/    # Feb monthly (~18 GiB)
├── 202603/                                # Partial March chain, left in place (not archived)
└── 2026-W11/                              ← NEW ACTIVE (weekly)
    └── vda.full.data
```

### March 31 — End of Month (Weekly Policy)

After three weekly boundaries, each week has been archived:

```
/mnt/backup/vms/prod-webserver/
├── 202602/.archives/chain-2026-03-01/    # 18 GiB
├── 202603/                                # 14 GiB (partial March chain, still in place)
├── 2026-W11/.archives/chain-2026-03-16/  # 14 GiB
├── 2026-W12/.archives/chain-2026-03-23/  # 14 GiB
├── 2026-W13/.archives/chain-2026-03-30/  # 14 GiB
└── 2026-W14/                              ← ACTIVE (~86 GiB total)
```

### April 1 — Policy Change: weekly → daily

As on March 10, the change does not archive the current chain: the last weekly chain stays as it is in `2026-W14/`. Daily policy means one full backup per day — storage-intensive. Each day boundary archives a single-full chain and starts a new one:

```
/mnt/backup/vms/prod-webserver/
├── ...previous periods...
├── 2026-W14/                              # Last weekly chain, left in place (not archived)
├── 20260401/.archives/chain-2026-04-02/  # 12.0 GiB each
├── 20260402/.archives/chain-2026-04-03/
├── ...
└── 20260407/                              ← ACTIVE (daily: YYYYMMDD)
```

### April 8 — Retention Limit Reached

With `RETENTION_DAYS=7` and 8 daily directories, the oldest (`20260401`) is purged:

```
├── 20260402/.archives/...        ← Oldest remaining
├── ...
└── 20260408/                     ← ACTIVE (~170 GiB total)
```

### April 15 — Policy Change: daily → monthly

Another policy change starts a monthly period, and again does not archive the current chain: the last daily chain stays as it is in `20260414/`. One chain is archived on this run, by the period boundary rather than by the change: `monthly` is the current policy again and `202603` is the VM's newest earlier monthly folder, so the boundary from `202603` to `202604` archives the partial March chain that had stayed in it since March 10:

```
/mnt/backup/vms/prod-webserver/
├── 202602/.archives/...                  # Feb monthly
├── 202603/.archives/chain-2026-04-15/    # Partial March, archived at this period boundary
├── 2026-W11 - W13/.archives/...          # Weekly archives
├── 2026-W14/                             # Last weekly chain, left in place
├── 20260408-13/.archives/...             # Daily archives
├── 20260414/                             # Last daily chain, left in place (7 daily folders kept by retention)
└── 202604/                               ← ACTIVE MONTHLY
    └── vda.full.data                     # ~178 GiB total
```

### Storage Summary

| Date | Policy | Active Chain | Event | Cumulative Storage |
|------|--------|--------------|-------|-------------------|
| Feb 28 | monthly | 202602 (28 pts) | — | ~18 GiB |
| Mar 1 | monthly | 202603 (1 pt) | Period boundary | ~30 GiB |
| Mar 10 | **weekly** | 2026-W11 (1 pt) | Policy change | ~44 GiB |
| Mar 31 | weekly | 2026-W14 (2 pts) | 3 weekly boundaries | ~86 GiB |
| Apr 1 | **daily** | 20260401 (1 pt) | Policy change | ~100 GiB |
| Apr 8 | daily | 20260408 (1 pt) | Retention purge | ~170 GiB |
| Apr 15 | **monthly** | 202604 (1 pt) | Policy change | ~178 GiB |

### Key Takeaways

1. **Policy change = old chain left in place, not archived** — a change between `daily`, `weekly` and `monthly` does not archive the old chain, whatever its age: the new policy's first backup is a full backup in the new policy's own period folder, and the old chain stays as it is in its old period folder, for [Tier 2 orphan retention](#tier-2-orphaned-policy-retention-age-based). (The archive step of a policy change runs on the new policy's folder, which is normally new, so it normally finds no chain to archive.) A change away from `accumulate` archives none of its chain: the flat chain and `<vm>/.archives/` stay in the VM folder, for the [stranded-chain reclaim](#stranded-accumulate-chains). A change to `accumulate` normally archives nothing: the old period folders stay, for [Tier 2 orphan retention](#tier-2-orphaned-policy-retention-age-based) (also for a shut-off VM whose backup goes ahead: the clearing of the VM folder before that backup leaves period folders in place). A change to `never` archives nothing: the VM is excluded, and the change is recorded in `config_events` (a VM newly matched by an `EXCLUDE_PATTERNS` entry resolves to `never` and is excluded and recorded the same way)
2. **Period boundary = automatic archive** — crossing a day/week/month boundary archives the entire chain
3. **Daily policy is expensive** — one full backup per day causes rapid storage growth
4. **Archive naming** — `chain-YYYY-MM-DD[.N]` date is when archived, not when the chain started
5. **Cross-policy orphans** — old-format directories from previous policies are handled by [Tier 2 orphan retention](#tier-2-orphaned-policy-retention-age-based)

---

## Known Issues & Mitigations

### virtnbdbackup Issues

| Issue | Description | Mitigation |
|-------|-------------|------------|
| #267 | Checkpoint bitmap corruption | 20% disk threshold, monthly rotation |
| #226 | Destination full causes corruption | Enhanced disk space checks |
| #223 | "bitmap not found in backing chain" | Auto-recovery option |
| #102 | FSFREEZE timeout on some guests | Timeout guard |

### VirtIO discard_granularity & Windows TRIM Performance

**Affects:** ALL Windows VMs using VirtIO disks (virtio-blk or virtio-scsi). Not setup-specific — this is a universal QEMU upstream default.

**Symptom:** `guest-fstrim` takes 3–15 minutes on a Windows VM with VirtIO disks, vs 1–3 seconds on Linux or SATA. The fstrim module logs a timeout warning or the backup stall exceeds `FSTRIM_WINDOWS_TIMEOUT`.

**Root Cause:** QEMU's `discard_granularity` property for all block device types defaults to `4294967295` (0xFFFFFFFF) — a sentinel value meaning "unset". When virtio-blk reports this to the guest, it resolves to the logical block size (typically 512 bytes). Windows then issues millions of individual 512-byte TRIM operations, each traversing the virtio ring and punching a separate hole in the qcow2 file. This is catastrophically slow.

Linux guests are unaffected because the Linux virtio-blk driver coalesces discard requests at the block layer regardless of the reported granularity.

SATA (ide-hd) guests work acceptably because AHCI handles TRIM via ATA Data Set Management commands at sector granularity through a different code path.

**QEMU evidence (all versions including 10.0.7):**
```
$ qemu-system-x86_64 -device virtio-blk-pci,help | grep discard_granularity
  discard_granularity=<size> -  (default: 4294967295)
```

**Performance impact (from Red Hat Bugzilla 2020998, 20 GB disk):**

| discard_granularity | virtio-blk time | virtio-scsi time |
|---|---|---|
| 4K (effective default) | 615s (~10 min) | 575s (~10 min) |
| 32K | 78s | 149s |
| 256K | 15s | 15s |
| 2M | 4s | 3s |
| 16M | 1.4s | 1.4s |
| **32M (recommended)** | **1.2s** | **1.7s** |

**Fix — libvirt XML (qemu:override):**

Add the `qemu:` XML namespace and override block to the domain XML. The `alias` must match each disk's device alias (visible in `virsh dumpxml`).

**Important: Every VirtIO disk with `discard='unmap'` needs its own override entry.** Missing even one disk causes slow TRIM for that volume. The pre-flight check in `check_discard_granularity()` will warn you about any missing overrides at backup time.

**Step 1 — Find your VirtIO disk aliases:**

```bash
# List all VirtIO disk aliases with discard enabled
virsh dumpxml <vm-name> | awk '
  /<disk / { in_disk=1; d=0; v=0; a="" }
  in_disk && /discard=.unmap/ { d=1 }
  in_disk && /bus=.virtio/ { v=1 }
  in_disk && /alias name=/ { s=$0; sub(/.*alias name=./, "", s); sub(/[^a-zA-Z0-9_-].*/, "", s); a=s }
  /<\/disk>/ { if (d && v && a != "") print a; in_disk=0 }
'
```

Example output for a Windows VM with two VirtIO disks and one SATA disk:

```
virtio-disk0    ← vda (OS disk)
virtio-disk1    ← vdb (data disk)
                   sata0-0-0 is not listed (SATA — not affected)
```

**Step 2 — Add the override block to the domain XML:**

Single-disk example (one VirtIO disk):

```xml
<domain type="kvm" xmlns:qemu="http://libvirt.org/schemas/domain/qemu/1.0">
  <!-- ... existing domain XML ... -->
  <qemu:override>
    <qemu:device alias="virtio-disk0">
      <qemu:frontend>
        <qemu:property name="discard_granularity" type="unsigned" value="33554432"/>
      </qemu:frontend>
    </qemu:device>
  </qemu:override>
</domain>
```

Multi-disk example (two VirtIO disks — vda and vdb):

```xml
<domain type="kvm" xmlns:qemu="http://libvirt.org/schemas/domain/qemu/1.0">
  <!-- ... existing domain XML ... -->
  <qemu:override>
    <qemu:device alias="virtio-disk0">
      <qemu:frontend>
        <qemu:property name="discard_granularity" type="unsigned" value="33554432"/>
      </qemu:frontend>
    </qemu:device>
    <qemu:device alias="virtio-disk1">
      <qemu:frontend>
        <qemu:property name="discard_granularity" type="unsigned" value="33554432"/>
      </qemu:frontend>
    </qemu:device>
  </qemu:override>
</domain>
```

> **Pattern:** One `<qemu:device alias="...">` block per VirtIO disk. The alias names increment automatically (`virtio-disk0`, `virtio-disk1`, etc.). SATA disks (`sata0-0-0`) do not need this fix.

The `xmlns:qemu` namespace declaration must be on the `<domain>` tag. The value `33554432` is 32 MiB in bytes — matching Microsoft Hyper-V's default. After editing, apply with `virsh define` and power-cycle the VM (reboot alone is not sufficient — the QEMU process must restart).

**Step 3 — Verify the fix:**

```bash
# Quick TRIM timing test (VM must be running with guest agent)
virsh qemu-agent-command <vm-name> --timeout 60 '{"execute":"guest-fstrim"}'
# Should complete in 1-3 seconds instead of minutes
```

**Fix — QEMU command line (non-libvirt):**
```bash
-device virtio-blk-pci,...,discard_granularity=32M
# or for virtio-scsi:
-device scsi-hd,...,discard_granularity=32M
```

**vmbackup pre-flight detection:** The `check_discard_granularity()` function runs automatically before FSTRIM for Windows VMs. It parses `virsh dumpxml`, identifies all VirtIO disks with `discard='unmap'`, cross-references the `<qemu:override>` section, and logs a warning with the exact XML fix for any disk missing the override. This runs once per VM per session.

**vmbackup timeout safety net:** The fstrim module detects Windows guests via `guest-get-osinfo` and applies `FSTRIM_WINDOWS_TIMEOUT=600s` (configurable) as a fallback. This allows unfixed VMs to complete trim within the timeout rather than being killed at 300s. However, applying the XML fix above is strongly recommended — it reduces trim from minutes to seconds.

**References:**
- [Red Hat Bugzilla 2020998](https://bugzilla.redhat.com/show_bug.cgi?id=2020998) — "Windows 10 TRIM/Discard causes all data to be rewritten" (CLOSED ERRATA)
- [RHBA-2023:2451](https://access.redhat.com/errata/RHBA-2023:2451) — virtio-win driver fix (viostor build 228+)
- [kvm-guest-drivers-windows #666](https://github.com/virtio-win/kvm-guest-drivers-windows/issues/666) — upstream issue
- [kvm-guest-drivers-windows PR #824](https://github.com/virtio-win/kvm-guest-drivers-windows/pull/824) — viostor driver fix
- QEMU source: `hw/block/virtio-blk.c` → `virtio_blk_update_config()` — sentinel fallback to `blk_size`

> **Note:** The virtio-win driver fix (RHBA-2023:2451) addresses the "Slab size is too small" error but does NOT fix the performance issue. Even with updated drivers, the QEMU `discard_granularity` override is required for fast TRIM.

### QEMU Agent Hang on FSTRIM Interruption

**Affects:** All guests (Windows and Linux) running the QEMU guest agent. Observed more frequently on Windows due to longer TRIM times on unfixed VMs.

**Symptom:** After interrupting a running `guest-fstrim` command (Ctrl+C during manual testing, or SIGTERM/SIGINT during a backup run), all subsequent `virsh qemu-agent-command` calls to that VM fail with:

```
error: Guest agent is not responding: QEMU guest agent is not connected
```

The VM itself continues to run normally — only the guest agent communication channel is broken.

**Root Cause:** The QEMU guest agent processes `guest-fstrim` synchronously. When the host-side `virsh` command is killed, the agent's internal state machine does not clean up properly. The virtio-serial channel enters a wedged state where the agent process is still running inside the guest but cannot accept new commands.

**Recovery:**
- **Immediate:** Power-cycle the VM (`virsh destroy` + `virsh start`). A simple `virsh reboot` is NOT sufficient — the QEMU process and virtio-serial channel must be fully torn down and recreated.
- **Inside the guest (if accessible):** Restart the QEMU guest agent service:
  - Linux: `systemctl restart qemu-guest-agent`
  - Windows: Restart the "QEMU Guest Agent" service in `services.msc`, or: `net stop QEMU-GA && net start QEMU-GA`

**Prevention:**
- Do NOT manually Ctrl+C a `guest-fstrim` command while it is running
- Apply the `discard_granularity` fix (see above) to ensure TRIM completes in seconds rather than minutes, reducing the window where interruption is likely
- vmbackup's interrupt handler avoids killing in-progress FSTRIM — the `_BACKUP_IN_PROGRESS` flag gates interrupt handling to prevent false chain-break markers

> **Note:** This is a known QEMU guest agent limitation, not a vmbackup bug. There is no upstream fix as of QEMU 10.0. The agent protocol does not support cancellation of in-progress commands.

### Configuration Options for Recovery

```bash
# Auto-recovery on checkpoint corruption
ENABLE_AUTO_RECOVERY_ON_CHECKPOINT_CORRUPTION="yes"  # yes|warn|no

# AUTO→FULL conversion on failure
CHECKPOINT_RETRY_AUTO_TO_FULL="yes"
CHECKPOINT_MAX_RETRIES_AUTO=1
```

**What `ENABLE_AUTO_RECOVERY_ON_CHECKPOINT_CORRUPTION` governs.** Real checkpoint corruption only:

- **A gap in the checkpoint sequence** — the VM's `virtnbdbackup.N` checkpoints are not numbered consecutively from 0.
- **A chain missing from its folder** — QEMU holds a chain's checkpoints, the VM's backup folder holds none of that chain's checkpoint files, and the folder was not empty when the run reached it: it still held other files of an earlier backup.
- **Stale checkpoint files** — the folder holds a chain's checkpoint files beside its backup data, but the QEMU checkpoints they belong to are gone, or the `.cpt` file is not valid.

For these, `yes` cleans up and forces a full backup (self-healing), `warn` logs the error with remediation steps and fails the VM's backup, and `no` fails it without them. Checkpoint files in a folder that holds no backup data (no `.data` files) are not governed by the setting: unless the checkpoint sequence also has a gap, vmbackup cleans them up and takes a full backup whatever the value.

**The start of a new chain is not corruption.** vmbackup starts a new chain on purpose at the first backup of a new period (day, week or month), when a shut-off VM's disks have changed since its last backup (the run first archives the chain in the folder), and whenever the VM's backup folder is missing or empty when the run reaches it. In each case QEMU can still hold the checkpoints of the chain the VM has left, while the folder holds no chain. Before 0.6.3 that was reported as a broken checkpoint chain, and refused under `warn` and `no`. It now goes ahead under all three values: the run logs one INFO line, `[Cleanup 2/2] Starting a new chain for VM: <vm> - clearing the QEMU checkpoints and bitmaps of the chain it has left, then taking a FULL backup`, clears those checkpoints and takes a full backup; a `--dry-run` of a backup into a missing or empty folder, or of a rotation-policy change, logs the same line and previews the clearing. The state check labels such a start `fresh_start` (see [Validation States](#validation-states)). The chain the VM has left stays in its own period folder, or in the `.archives/` folder the run moved it to, and is left to retention.

**The retry after a failed backup attempt.** Before it retries, vmbackup archives a chain it finds in the folder and checks the state again. With `yes`, the retry is a new start like those above when the run has archived the folder's chain itself. With `warn` and `no` the retry is unchanged: it is still reported as a broken checkpoint chain and its cleanup is refused, as before 0.6.3. Where the run has archived no chain and the retry finds QEMU checkpoints with no chain in the folder, that is a broken chain under every value, handled as the setting says.

**A missing or empty folder is a normal start, whatever the cause.** vmbackup does not ask why the folder is missing or empty. A folder taken away by hand counts, and so does an unmounted backup store, where vmbackup finds only the empty directory underneath. Before 0.6.3, `warn` and `no` stopped the VM's backup in that state; it now goes ahead whatever the value. vmbackup also creates a missing backup path at start-up, so a backup path below the mount point is no protection, and with replication in `mirror` sync mode that night's replication makes the replicas match the near-empty folder. So make sure the backup store is mounted before vmbackup starts — for example with `RequiresMountsFor=` for the backup path in a drop-in for the vmbackup unit (`sudo systemctl edit vmbackup.service`), as [Per-VM Mounts Under the Backup Path](#per-vm-mounts-under-the-backup-path) shows for mounts below it:

```ini
[Unit]
RequiresMountsFor=/path/to/backups
```

Empty means holding no entry at all. A folder that an earlier run has already written into is not empty — it holds that run's `.full-backup-month` marker, and a running VM's `.agent-status` file, or the `.archives/` of a shut-off VM whose chain the run archived — so with QEMU checkpoints and no chain in it, it is the second case above, and the setting applies.

### rclone Settings Outside vmbackup's Configuration

**Affects:** cloud replication, wherever rclone receives settings that vmbackup neither sets nor inspects.

**Symptom:** none when it happens — the run can succeed while the replica lacks files rclone skipped.

**Root Cause:** rclone takes settings from its environment and from `rclone.conf` as well as from its command line. Any `RCLONE_*` variable in vmbackup's environment reaches it — for example one set in a systemd drop-in for `vmbackup.service`, or exported from a configuration file vmbackup sources (they are bash, so an `export` there is inherited by rclone) — and so do options in the `rclone.conf` rclone reads. vmbackup builds rclone's filters only from its own replication settings and does not check rclone's environment or `rclone.conf` for others. A filtering setting made there — a maximum file age, an exclude list or filter file, one-file-system — can make rclone copy less than vmbackup asked for and still exit successfully, so the run can be reported as successful for an incomplete replica.

**Mitigation:** make every filtering choice through vmbackup's own replication settings (scope, sync mode, `CLOUD_REPLICATION_VM_EXCLUDE`, size limits), and keep filter options out of rclone's environment and out of `rclone.conf` for the remote vmbackup uses.

### Per-VM Mounts Under the Backup Path

**Affects:** a backup path where a VM's backup folder, or a folder inside it, is a separate mount.

**Symptom:** if that mount is missing while vmbackup runs, a replication destination in `mirror` sync mode removes from the replica what the missing mount held; where the missing mount is the VM's folder, or its current period's folder, the VM's new backups are also written to the filesystem underneath.

**Root Cause:** vmbackup does not check for mounts under the backup path. When it considers a VM for backup, it creates the VM's backup folder (with the current period's folder, under a periodic policy) if it is missing — on the filesystem underneath, when the absent mount is that folder — and a backup it then takes is written there. A `mirror` destination makes the replica match the backup path as it stands (the `local` transport with `rsync --delete`, cloud replication with `rclone sync`), so whatever the missing mount held is deleted from the replica.

**Mitigation:** keep the whole backup path on one filesystem, or make sure every per-VM mount is present before vmbackup starts — for example with `RequiresMountsFor=` in a drop-in for the vmbackup unit (`sudo systemctl edit vmbackup.service`):

```ini
[Unit]
RequiresMountsFor=/path/to/backups/my-vm
```

### Mounts Inside an `accumulate` VM's Archives

**Affects:** an `accumulate` VM with `ACCUMULATE_RETAIN_POINTS` set and a separate mount at or inside one of its archived chains (`<vm>/.archives/chain-*`).

**Symptom:** a chain that is itself a mount point is refused on every pass and removal for that VM stops there, while `--dry-run` still lists it under `Would remove`. A mount inside a chain is worse: its contents are deleted along with the chain.

**Root Cause:** the [cap](#accumulate-archive-retention) removes a chain by first renaming it whole within `.archives/` and then deleting it. A chain that is a mount point cannot be renamed, so its removal is refused with an ERROR — recorded as `safety_check_failed` when the mount comes from another filesystem, caught before the rename, or `move_failed` when it is a bind mount of the same filesystem, whose rename fails — and removal for the VM stops there, keeping every newer chain. The dry run never attempts the rename, so it cannot tell. A mount inside a chain moves with the chain when it is renamed aside, and the deletion then removes the mounted filesystem's contents with the rest of the chain, stopping only at the mount point itself, which is left behind as a removal leftover (see [Accumulate Archive Retention](#accumulate-archive-retention)).

**Mitigation:** mount nothing at or inside `<vm>/.archives/`.

### A VM Switched Away From `accumulate`

**Affects:** a VM whose rotation policy is changed from `accumulate` to `daily`, `weekly`, `monthly` or `never`, and the Tier 2 step that reclaims the chain it leaves behind (see [Stranded `accumulate` chains](#stranded-accumulate-chains)).

- **A VM that stays shut off after a change to `daily`, `weekly` or `monthly` keeps its old chain until it is backed up.** Under the default `SKIP_OFFLINE_UNCHANGED_BACKUPS=true` an unchanged shut-off VM is skipped every night, and the change is dated only from the VM's first successful backup under the new policy. Until then the chain is kept, and each time retention runs for the VM it logs a WARN and records a `flip_unestablished` row. **Mitigation:** to have it aged sooner, start the VM, or set `SKIP_OFFLINE_UNCHANGED_BACKUPS=false` for one run (which backs up every shut-off VM of the instance).
- **A VM folder that is a symbolic link is never reclaimed.** A storage layout vmbackup never creates: a VM folder under `BACKUP_PATH` that is itself a symbolic link is not followed, so the chain in it is left alone, without a report. **Mitigation:** keep each VM's folder a real directory, or remove the old chain by hand.
- **A `never` VM's old chain can be removed during a restore.** A `never` VM reaches retention through the excluded path, which takes no per-VM lock, so — as its period directories already can — its stranded chain can be removed while a restore of that VM is running. **Mitigation:** restore a `never` VM's old chain outside the backup window, or copy it aside first.
- **An accidental policy change counts as a change.** If `vm_overrides.conf` is lost or replaced — for example on a package upgrade (see [Config File Protection](#config-file-protection-conffiles)) — an `accumulate` VM falls back to the default policy, and its history can be reclaimed `RETENTION_ORPHAN_MAX_AGE_DAYS` later. **Mitigation:** after any upgrade, check `vm_overrides.conf` for `.dpkg-old` / `.dpkg-dist` files beside it, and that each VM's policy is the one intended.
- **Config instances sharing one `BACKUP_PATH`** (each instance needs its own). A stranded chain of a VM that another instance has also backed up is kept and reported each time retention runs for it, never reclaimed; the same holds after an instance is renamed while keeping its `BACKUP_PATH`. **Mitigation:** give each instance its own `BACKUP_PATH`, for example `/mnt/backup/prod/` and `/mnt/backup/dev/`. A chain already kept this way, or after a rename, can be removed by hand.

### Backup Directories of VMs Gone From libvirt

**Affects:** the nightly check and reclaim of backup directories whose VM is not in libvirt (see [Backup Directories Whose VM Is Not in libvirt](#backup-directories-whose-vm-is-not-in-libvirt)). Wherever an entry below says a directory is reclaimed, that means its period folders and what vmbackup itself wrote at its top level: for a VM on `accumulate`, its whole chain and its `.archives/`.

- **One `BACKUP_PATH` shared by two hosts is not supported.** Each host checks the directories against its own libvirt, so it treats the other host's VMs as not in libvirt, and reclaims their directories once the grace period runs out. **Mitigation:** give each host its own `BACKUP_PATH`.
- **A copy or a rename of a VM's backup directory left under `BACKUP_PATH` is reclaimed too.** `BACKUP_PATH` belongs to vmbackup, and the check knows a directory only by its name. A directory placed there by hand — `myvm.bak`, a copy of the directory of `myvm`; or that directory itself, renamed `myvm.old` — is not the folder of any VM libvirt lists, and the catalogue's backup records lie under another path. Where its name is one vmbackup could itself have written for a VM (only letters, digits, `.`, `_` and `-`, not beginning with `_` or `.`), it is taken for the backup directory of a VM of that name that is not in libvirt. (With any other character in its name it is reported every night but not counted down, `its VM name is unresolved`; with a name beginning with `_` or `.` it is left alone.) Every full run reports it with the countdown, in the log and in the email, for example `Backup directory /path/to/backups/myvm.bak belongs to a VM that is not in libvirt (VM 'myvm.bak'): 7 days remaining until its backups are deleted (on or after 2026-10-08)`. Once the grace period has run out, its period folders go, as they did when the check counted period folders only, and now with them every entry at its top level that carries one of vmbackup's names, a copied `accumulate` chain and its `.archives/` included. The protection flag does not help: it is read under the name the directory resolves to, the catalogue holds no chain row under that name, and a flag set for the original VM does not cover the copy. A file of your own added to the directory does not keep the backups either: that file and the directory stay, the backups go. The same holds for the directory of any deleted VM after the catalogue was lost or recreated: it is counted under its own name, and no flag protects it. **Mitigation:** keep copies outside `BACKUP_PATH`. A directory that is already counting down can be moved out at any time before its date; `RETENTION_ORPHAN_ENABLED="false"` or a longer grace period holds every such directory back.
- **Leftovers that are not on vmbackup's list keep a directory in place.** The reclaim removes an entry only when its name and kind are on the list of vmbackup's own entries. A directory that holds anything else stays, and once the rest has gone every full run reports it as `will not be deleted automatically - it holds only content vmbackup did not write`, until someone removes the leftover. Such entries can come from vmbackup, its backup engine or vmrestore: a `*.tmp` file left by an interrupted backup; a file under one of the old-format names `*.qcow2`, `*.img`, `*.raw`, `*.backup` or `*.tar.gzip`, which vmbackup clears before a backup only while the VM is still backed up, and which could as well be a disk image of your own; a firmware or NVRAM copy whose name matches none of the four firmware patterns of the list (`*_VARS.fd`, `*_VARS.fd.virtnbdbackup.*`, `OVMF_CODE*.fd`, `OVMF_CODE*.fd.virtnbdbackup.*`), where a VM's loader or NVRAM file is named otherwise; and a `_state` folder inside the VM's folder, which a `vmrestore` given that folder as its backup path can leave there. **Mitigation:** the INFO line beside the nightly WARN names the first five such entries. Check them, then remove them, or the whole directory, by hand.
- **A VM that libvirt itself fails to list is treated as absent** — for example one whose definition libvirt cannot load after an upgrade. Its directory is reported every night and reclaimed once the grace period runs out. **Mitigation:** fix the definition, or set `RETENTION_ORPHAN_ENABLED="false"` while repairing it.
- **With email off, or with success emails off on a successful run, the countdown is only in the log.** With email disabled (`EMAIL_ENABLED`), no run emails it. With `EMAIL_ON_SUCCESS="no"`, a successful run sends no email — the stranded-directory WARN lines do not make a run partial or failed — while a partial run still emails the countdown, and so does a failed run unless `EMAIL_ON_FAILURE="no"`. Where no email is sent, only the WARN lines in the log carry the countdown, and Slack carries none. **Mitigation:** keep `EMAIL_ON_SUCCESS="yes"`, or watch the log for `belongs to a VM that is not in libvirt`.
- **A rebuilt or disaster-recovery host.** There, a directory whose VM is not yet restored counts down from vmbackup's first full run on that host — or from earlier, if a restored catalogue already holds its countdown — and is reclaimed once the grace period runs out. `BACKUP_PATH` belongs to vmbackup: every directory in it is treated as a VM's backup directory. **Mitigation:** restore the VMs before the countdown runs out, or set `RETENTION_ORPHAN_ENABLED="false"` or a longer `RETENTION_ORPHAN_DIR_GRACE_DAYS` before vmbackup's first run there; keep anything that is not a VM's backups outside `BACKUP_PATH`.
- **`BACKUP_PATH` must be on case-sensitive storage.** On case-insensitive storage (a CIFS/SMB mount, or an ext4 directory with casefold enabled), a VM renamed in libvirt only by letter case keeps writing into its old folder. The nightly check compares names exactly, so it treats that folder as belonging to a VM that is no longer in libvirt, and reclaims the live VM's backups once the grace period runs out. **Mitigation:** keep `BACKUP_PATH` on case-sensitive storage; otherwise never rename a VM by case alone, or set `RETENTION_ORPHAN_ENABLED="false"`.
- **Config instances sharing one `BACKUP_PATH`** also share the countdown of each directory whose VM has left libvirt, and each instance counts with its own settings. An instance that does not count the directory — orphan retention off, or a rotation policy it does not recognise for that VM name — closes the countdown each time it runs, so the others' countdowns keep starting over: nothing is reclaimed, although their reports show a countdown. With different grace periods, the instance with the shortest reclaims first, while the others still report their own, longer counts. **Mitigation:** give each instance its own `BACKUP_PATH`; each instance needs its own. To keep them in one location, use a folder per instance under it, such as `/mnt/backup/prod/` and `/mnt/backup/dev/`.

### sqlite3 Output Settings in `~/.sqliterc`

**Affects:** a host where root has a `~/.sqliterc`, the per-user configuration file the `sqlite3` command-line tool reads, containing settings that change sqlite3's output — headers, output modes, echo, timers, separators. vmbackup neither creates nor configures this file.

**Symptom:** vmbackup can misread its own catalogue queries. With `ACCUMULATE_RETAIN_POINTS` set, the effect on the cap is on the safe side: the cap reads the VM's protection flag as unreadable and keeps the VM's archived chains — they stop being removed and their space is not reclaimed, but no backup is lost. Other catalogue reads can be misread too, and not always on the safe side: with `.headers on`, for example, the protection check retention makes before removing a period folder reads a protected period (one whose chain has `purge_eligible=0`, a flag no vmbackup command sets, so this matters only for one set by hand in the catalogue) as unprotected, so retention can remove a period folder its protection flag should keep.

**Root Cause:** vmbackup reads the catalogue through the `sqlite3` tool, which applies `~/.sqliterc` before running each query. Most of vmbackup's queries expect sqlite3's default output shape, so a setting that adds a header line, changes the output mode or separator, or echoes the query changes what vmbackup reads back.

**Mitigation:** keep output-changing settings out of root's `~/.sqliterc`, or have none.

---

## Exit Codes

`vmbackup` returns categorised exit codes so monitoring systems can distinguish *why* a run failed without scraping logs. Backward-compatible — `if vmbackup; then` and `(( $? != 0 ))` patterns continue to work.

| Code | Meaning | Example trigger |
|------|---------|-----------------|
| 0    | Success | Normal completion, `--help`, `--version`, dry-run, `--cancel-replication` |
| 1    | General error | Backup session ended with one or more VM failures; a real `--prune` of a NAMED VM refused because its rotation policy value is not one of the five known policies — the `--dry-run` preview of that same command reports the refusal and exits 0, so a preview cannot be used to test for this case |
| 2    | Configuration error | Missing config file, named instance not found, not running as root |
| 3    | Lock conflict | Another vmbackup session already running |
| 4    | Storage error | Backup destination unreachable, disk full, scratch path missing |
| 5    | VM problem | Targeted VM not found in libvirt |
| 6    | External tool failure | Dependency check on external tool failed; cloud upload errors. *Note:* `virtnbdbackup` failures during a backup pipeline are reported as `1` (see SQLite session row and email report for tool-level detail). |
| 7    | CLI usage error | Unknown flag, missing required argument, mutually exclusive flags combined |
| 8    | Missing dependency | Required tool not installed, integration module not found |
| 130  | SIGINT (Ctrl-C) | Shell convention 128 + 2 |
| 143  | SIGTERM | Shell convention 128 + 15 |

Symmetric with `vmrestore` — the same number means the same category in both tools, so monitoring rules can be written once and applied to either binary.

**Monitoring integration patterns:** page on 4 or 6 (storage/tool — usually needs immediate attention), log-only on 3 (lock conflicts often resolve on next cron run), alert on 8 (deployment problem).

