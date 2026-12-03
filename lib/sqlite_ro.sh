#!/usr/bin/env bash
#################################################################################
# SQLite Read-Only Module for VM Backup Tools
#
# Read-only / utility subset carved from lib/sqlite_module.sh (Phase 4,
# UNI-605). Provides the query API and helpers used by:
#   - vmbackup --status (modules/status_module.sh)
#   - future vmrestore --list enrichment
#   - any consumer that needs to read the vmbackup database without the
#     full writer module overhead
#
# Read-only contract (FF-176):
#   - No INSERT / UPDATE / DELETE / CREATE / ALTER statements.
#   - query_only is PER-CONNECTION and does NOT persist across connections,
#     so enforcement is NOT a one-time init setting: EVERY sqlite3 invocation
#     in this lib runs through the _sqro wrapper, which sets PRAGMA
#     query_only=ON on that connection before any SQL executes. A write routed
#     through any query path is refused at statement level ('attempt to write a
#     readonly database', non-zero rc) and the DB is left byte-unmodified.
#   - The DB is opened read-write at the file level (NOT mode=ro / -readonly),
#     so a live WAL (-wal/-shm) is read/recovered normally; refusal is purely
#     at the SQL statement level.
#   - WAL mode is set by the writer at sqlite_init_database time; readers
#     inherit it (concurrent reader/writer is safe).
#
# Entry point:
#   sqlite_init_readonly        # locate DB, smoke-test readability, set
#                               # SQLITE_DB_PATH and SQLITE_MODULE_AVAILABLE.
#                               # (Read-only enforcement is per-connection via
#                               # _sqro, not a persistent init-time setting.)
#                               # Caller must export BACKUP_PATH (and
#                               # optionally STATE_DIR) before calling.
#
# Sourcing pattern:
#   - Direct consumers:  source lib/sqlite_ro.sh
#   - Via writer module: lib/sqlite_module.sh sources this file at the top
#     so writer functions can call helpers like _sql_escape and
#     _sqlite_check_dependency without duplication.
#
# Guard variable: _SQLITE_RO_LOADED (distinct from _SQLITE_MODULE_LOADED so
# the writer module can source this file without colliding with its own
# load guard).
#
#################################################################################

# UNI-321: idempotency guard — re-source is a no-op once sqlite_init_readonly is defined.
declare -F sqlite_init_readonly >/dev/null 2>&1 && return 0

# Module-state default (FF-87): sqlite_ro.sh may be sourced standalone on a
# DR/restore host where sqlite_module.sh (whose declare -g normally supplies the
# 0-default) is absent. Initialise the availability flag at load so the read
# gates and sqlite_is_available never expand an unset var under the restore
# binary's `set -u` (an rc-127 abort at the start of restore). Preserve any
# value an already-loaded writer module set.
declare -g SQLITE_MODULE_AVAILABLE="${SQLITE_MODULE_AVAILABLE:-0}"

# Escape single quotes for SQL strings.
# Single-quote doubling ('→'') is the ONLY escape needed for SQLite string
# literals. Unlike MySQL/PostgreSQL, SQLite does not interpret backslash
# sequences (\n, \t, etc.) inside quoted strings. NUL bytes cannot appear
# in bash variables (truncated at NUL), so they are not a concern.
# VM names are further sanitised by sanitize_vm_name() ([a-zA-Z0-9._-])
# before reaching any path- or key-derived SQL value.
# Usage: escaped=$(_sql_escape "$value")
_sql_escape() {
    printf '%s' "${1//\'/\'\'}"
}

# Check if sqlite3 is available
_sqlite_check_dependency() {
    if ! command -v sqlite3 &>/dev/null; then
        log_warn "$SQLITE_MODULE_NAME" "_sqlite_check_dependency" \
            "sqlite3 not found - SQLite logging disabled"
        return 1
    fi
    return 0
}

# FF-176: read-only SQL enforcement wrapper. query_only is PER-CONNECTION and
# does NOT persist across connections, so EVERY sqlite3 call in this lib routes
# through _sqro, which sets PRAGMA query_only=ON on the connection BEFORE any
# positional SQL or heredoc-fed stdin executes. The assignment form
# 'query_only=ON' is SILENT (emits no result row) — the bare query form
# 'query_only;' WOULD echo a value and corrupt captured output. -cmd composes
# with -csv/-header/-separator flags and heredocs. The DB opens in the normal
# read-write file mode (NOT mode=ro / -readonly), so a live -wal/-shm is
# read/recovered normally; a write is refused at STATEMENT level ('attempt to
# write a readonly database', non-zero rc). `command` bypasses any sqlite3
# shell function; "$@" is set -u safe (vmrestore sources this under set -u).
_sqro() {
    command sqlite3 -cmd 'PRAGMA query_only=ON;' "$@"
}

# Initialize database in read-only mode for --status queries
# No mkdir, no WAL, no migrations, no session tracking
# Sets: SQLITE_DB_PATH, SQLITE_MODULE_AVAILABLE
# Returns: 0 on success, 1 on failure
sqlite_init_readonly() {
    if ! command -v sqlite3 &>/dev/null; then
        echo "Error: sqlite3 not found" >&2
        return 1
    fi

    local state_dir="${STATE_DIR:-${BACKUP_PATH%/}/_state}"
    SQLITE_DB_PATH="${state_dir}/vmbackup.db"

    if [[ ! -f "$SQLITE_DB_PATH" ]]; then
        echo "No backup database found at $SQLITE_DB_PATH" >&2
        return 1
    fi

    if ! _sqro "$SQLITE_DB_PATH" "PRAGMA query_only=ON; SELECT 1;" &>/dev/null; then
        echo "Database not accessible: $SQLITE_DB_PATH" >&2
        return 1
    fi

    SQLITE_MODULE_AVAILABLE=1
    return 0
}

# Run a sqlite3 query with the appropriate output format
# Arguments:
#   $1 - output_mode: pipe (default) or csv
#   $2 - SQL query string
# Uses: SQLITE_DB_PATH
_sqlite_query_formatted() {
    local output_mode="${1:-pipe}"
    local sql="$2"

    if [[ "$output_mode" == "csv" ]]; then
        _sqro -csv -header "$SQLITE_DB_PATH" "$sql"
    else
        _sqro -separator '|' -header "$SQLITE_DB_PATH" "$sql"
    fi
}

# Get session summary for the last N days
# Arguments:
#   $1 - days (default 1 = today)
#   $2 - output_mode: pipe (default) or csv
# Reads (env):
#   CONFIG_INSTANCE        - default "default"; restricts results to one instance
#   STATUS_ALL_INSTANCES   - if "true", omits the instance filter (cross-instance view)
# Returns: Session summary rows including 3 trailing row-count columns
#          (vm_rows, repl_rows, retention_rows) for job-type classification
sqlite_query_today_sessions() {
    local days="${1:-1}"
    local output_mode="${2:-pipe}"
    # FF-177: reject a non-integer days (e.g. a '7d' typo) before it splices
    # into datetime('now','-$days days') and yields a silently empty report.
    [[ "$days" =~ ^[1-9][0-9]*$ ]] || days=1

    if [[ "$SQLITE_MODULE_AVAILABLE" -ne 1 ]]; then
        return 1
    fi

    local instance_filter=""
    if [[ "${STATUS_ALL_INSTANCES:-false}" != "true" ]]; then
        local instance="${CONFIG_INSTANCE:-default}"
        local esc_instance="${instance//\'/\'\'}"
        instance_filter="AND instance = '$esc_instance'"
    fi

    _sqlite_query_formatted "$output_mode" \
        "SELECT s.id, COALESCE(s.instance, '<unknown>') as instance,
                COALESCE(s.session_type, '') as session_type, s.start_time,
                COALESCE(s.duration_sec, 0) as duration_sec, s.status,
                s.vms_success, s.vms_failed, COALESCE(s.vms_skipped, 0) as vms_skipped,
                COALESCE(s.bytes_total, 0) as bytes_total,
                (SELECT COUNT(*) FROM vm_backups       vb WHERE vb.session_id = s.id) AS vm_rows,
                (SELECT COUNT(*) FROM replication_runs rr WHERE rr.session_id = s.id) AS repl_rows,
                (SELECT COUNT(*) FROM retention_events re WHERE re.session_id = s.id) AS retention_rows
         FROM sessions s
         WHERE s.start_time >= datetime('now', '-$days days')
           $instance_filter
         ORDER BY s.start_time DESC;"
}

# Get per-VM backup rows for a specific session (for --status VM breakdown)
# Returns sanitized 6-column rows for display: vm_name, state, type, status, bytes, duration_sec
# Arguments:
#   $1 - session_id
# Returns: One row per VM in the session: vm_name, state, type, status, bytes, duration_sec
sqlite_query_session_vm_backups_display() {
    local session_id="$1"
    # FF-177: numeric-only session_id (rejects empty and non-integer) before it
    # splices into "WHERE session_id = $session_id".
    [[ "$session_id" =~ ^[0-9]+$ ]] || return 1

    [[ "$SQLITE_MODULE_AVAILABLE" -ne 1 ]] && return 1
    [[ -z "$session_id" ]] && return 1

    _sqro -separator '|' "$SQLITE_DB_PATH" \
        "SELECT vm_name,
                COALESCE(NULLIF(vm_status, ''), '-') as state,
                CASE WHEN LOWER(COALESCE(backup_type,'')) IN
                         ('running','shut off','shut-off','paused','crashed',
                          'pmsuspended','idle','off','auto','none','')
                     THEN '-'
                     ELSE backup_type
                END as type,
                CASE WHEN LOWER(COALESCE(status,'')) IN
                         ('auto','none','unknown','')
                     THEN '-'
                     ELSE COALESCE(status, '-')
                END as status,
                CASE WHEN COALESCE(bytes_written, 0) > 0 THEN bytes_written
                     WHEN COALESCE(total_dir_bytes, 0) > 0 THEN total_dir_bytes
                     WHEN COALESCE(chain_size_bytes, 0) > 0 THEN chain_size_bytes
                     ELSE 0 END as bytes,
                COALESCE(duration_sec, 0) as duration_sec
         FROM vm_backups
         WHERE session_id = $session_id
         ORDER BY vm_name;" 2>/dev/null
}

# Get aggregated retention summary for a single session (for --status prune detail)
# Returns one pipe-delimited row:
#   actions_total | actions_ok | actions_failed | freed_bytes_total | vm_count |
#   action_types | target_types | delete_count | evaluate_count | skip_count
# Arguments:
#   $1 - session_id
sqlite_query_session_retention_summary() {
    local session_id="$1"
    # FF-177: numeric-only session_id (rejects empty and non-integer) before it
    # splices into "WHERE session_id = $session_id".
    [[ "$session_id" =~ ^[0-9]+$ ]] || return 1

    [[ "$SQLITE_MODULE_AVAILABLE" -ne 1 ]] && return 1
    [[ -z "$session_id" ]] && return 1

    _sqro -separator '|' "$SQLITE_DB_PATH" \
        "SELECT COALESCE(COUNT(*), 0) AS actions_total,
                COALESCE(SUM(CASE WHEN success = 1 THEN 1 ELSE 0 END), 0) AS actions_ok,
                COALESCE(SUM(CASE WHEN success = 0 THEN 1 ELSE 0 END), 0) AS actions_failed,
                COALESCE(SUM(COALESCE(freed_bytes, 0)), 0) AS freed_bytes_total,
                COALESCE(COUNT(DISTINCT vm_name), 0) AS vm_count,
                COALESCE(GROUP_CONCAT(DISTINCT action), '') AS action_types,
                COALESCE(GROUP_CONCAT(DISTINCT target_type), '') AS target_types,
                COALESCE(SUM(CASE WHEN action = 'delete'   THEN 1 ELSE 0 END), 0) AS delete_count,
                COALESCE(SUM(CASE WHEN action = 'evaluate' THEN 1 ELSE 0 END), 0) AS evaluate_count,
                COALESCE(SUM(CASE WHEN action = 'skip'     THEN 1 ELSE 0 END), 0) AS skip_count
         FROM retention_events
         WHERE session_id = $session_id;" 2>/dev/null
}

# Get per-session replication runs (for --status replicate-only / mixed footer)
# Returns pipe-delimited rows ordered by start_time:
#   endpoint_name | endpoint_type | transport | status |
#   bytes_transferred | files_transferred | duration_sec | error_message
# Arguments:
#   $1 - session_id
sqlite_query_session_replication_summary() {
    local session_id="$1"
    # FF-177: numeric-only session_id (rejects empty and non-integer) before it
    # splices into "WHERE session_id = $session_id".
    [[ "$session_id" =~ ^[0-9]+$ ]] || return 1

    [[ "$SQLITE_MODULE_AVAILABLE" -ne 1 ]] && return 1
    [[ -z "$session_id" ]] && return 1

    _sqro -separator '|' "$SQLITE_DB_PATH" \
        "SELECT COALESCE(endpoint_name, '<unknown>') AS endpoint_name,
                COALESCE(endpoint_type, '-')         AS endpoint_type,
                COALESCE(transport, '-')             AS transport,
                COALESCE(status, '-')                AS status,
                COALESCE(bytes_transferred, 0)       AS bytes_transferred,
                COALESCE(files_transferred, 0)       AS files_transferred,
                COALESCE(duration_sec, 0)            AS duration_sec,
                COALESCE(error_message, '')          AS error_message
         FROM replication_runs
         WHERE session_id = $session_id
         ORDER BY start_time;" 2>/dev/null
}

# Get VM backup history
# Arguments:
#   $1 - vm_name
#   $2 - limit (default 10)
#   $3 - output_mode: pipe (default) or csv
# Returns: Recent backup records for the VM
sqlite_query_vm_history() {
    local vm_name="$1"
    local limit="${2:-10}"
    local output_mode="${3:-pipe}"
    # FF-177: reject a non-integer limit before it splices into LIMIT $limit.
    [[ "$limit" =~ ^[1-9][0-9]*$ ]] || limit=10
    
    if [[ "$SQLITE_MODULE_AVAILABLE" -ne 1 ]]; then
        return 1
    fi
    
    local esc_vm_name="${vm_name//\'/\'\'}"
    _sqlite_query_formatted "$output_mode" \
        "SELECT s.start_time, vb.backup_type, vb.status, vb.bytes_written, vb.duration_sec
         FROM vm_backups vb
         JOIN sessions s ON vb.session_id = s.id
         WHERE vb.vm_name = '$esc_vm_name'
         ORDER BY s.start_time DESC
         LIMIT $limit;"
}

# Get last successful backup for a VM
# Arguments:
#   $1 - vm_name
#   $2 - output_mode: pipe (default) or csv
# Returns: Single row with last successful backup info
sqlite_query_last_success() {
    local vm_name="$1"
    local output_mode="${2:-pipe}"
    
    if [[ "$SQLITE_MODULE_AVAILABLE" -ne 1 ]]; then
        return 1
    fi
    
    local esc_vm_name="${vm_name//\'/\'\'}"
    _sqlite_query_formatted "$output_mode" \
        "SELECT s.start_time, vb.backup_type, vb.backup_path, vb.bytes_written
         FROM vm_backups vb
         JOIN sessions s ON vb.session_id = s.id
         WHERE vb.vm_name = '$esc_vm_name' AND vb.status = 'success'
         ORDER BY s.start_time DESC
         LIMIT 1;"
}

# Get failed VMs in the last N days
# Arguments:
#   $1 - days (default 7)
#   $2 - output_mode: pipe (default) or csv
# Returns: List of VMs with failure counts
sqlite_query_recent_failures() {
    local days="${1:-7}"
    local output_mode="${2:-pipe}"
    # FF-177: reject a non-integer days (e.g. a '7d' typo) before it splices
    # into datetime('now','-$days days') and yields a silently empty report.
    [[ "$days" =~ ^[1-9][0-9]*$ ]] || days=7
    
    if [[ "$SQLITE_MODULE_AVAILABLE" -ne 1 ]]; then
        return 1
    fi
    
    _sqlite_query_formatted "$output_mode" \
        "SELECT vm_name, COUNT(*) as failures, MAX(s.start_time) as last_failure
         FROM vm_backups vb
         JOIN sessions s ON vb.session_id = s.id
         WHERE vb.status = 'failed' 
           AND s.start_time >= datetime('now', '-$days days')
         GROUP BY vm_name
         ORDER BY failures DESC;"
}

# Get replication status for the last N days
# Arguments:
#   $1 - days (default 1 = today)
#   $2 - output_mode: pipe (default) or csv
# Returns: Replication runs for recent sessions
sqlite_query_today_replications() {
    local days="${1:-1}"
    local output_mode="${2:-pipe}"
    # FF-177: reject a non-integer days (e.g. a '7d' typo) before it splices
    # into datetime('now','-$days days') and yields a silently empty report.
    [[ "$days" =~ ^[1-9][0-9]*$ ]] || days=1
    
    if [[ "$SQLITE_MODULE_AVAILABLE" -ne 1 ]]; then
        return 1
    fi
    
    _sqlite_query_formatted "$output_mode" \
        "SELECT rr.start_time, rr.endpoint_name, rr.endpoint_type, rr.transport, rr.status, 
                rr.bytes_transferred, rr.duration_sec
         FROM replication_runs rr
         JOIN sessions s ON rr.session_id = s.id
         WHERE s.start_time >= datetime('now', '-$days days')
         ORDER BY rr.start_time DESC;"
}

# Get chain health summary or detail for --status --chains
# Arguments:
#   $1 - vm_name (empty = summary, set = detail for that VM)
#   $2 - output_mode: pipe (default) or csv
# Returns: Chain health rows grouped by VM (summary) or per-chain (detail)
sqlite_query_chain_health() {
    local vm_name="${1:-}"
    local output_mode="${2:-pipe}"

    [[ "$SQLITE_MODULE_AVAILABLE" -ne 1 ]] && return 1

    if [[ -z "$vm_name" ]]; then
        # Summary: one row per VM
        _sqlite_query_formatted "$output_mode" \
            "SELECT vm_name,
                    SUM(CASE WHEN chain_status = 'active' THEN 1 ELSE 0 END) as active,
                    SUM(CASE WHEN chain_status = 'archived' THEN 1 ELSE 0 END) as archived,
                    SUM(CASE WHEN chain_status = 'purged' THEN 1 ELSE 0 END) as purged,
                    SUM(total_checkpoints) as checkpoints,
                    SUM(restorable_count) as restorable,
                    SUM(CASE WHEN broken_at IS NOT NULL THEN 1 ELSE 0 END) as broken,
                    SUM(COALESCE(archive_size_bytes, 0)) as archive_size_bytes,
                    MIN(first_backup) as first_backup,
                    MAX(last_backup) as last_backup
             FROM chain_health
             WHERE chain_status NOT IN ('deleted')
             GROUP BY vm_name
             ORDER BY vm_name;"
    else
        # Detail: one row per chain for a VM
        local esc_vm="${vm_name//\'/\'\'}"
        _sqlite_query_formatted "$output_mode" \
            "SELECT period_id, chain_status as status,
                    COALESCE(rotation_policy, '') as policy,
                    total_checkpoints as checkpoints,
                    restorable_count as restorable,
                    CASE WHEN broken_at IS NOT NULL THEN 1 ELSE 0 END as broken,
                    COALESCE(archive_size_bytes, '') as archive_size_bytes,
                    first_backup, last_backup
             FROM chain_health
             WHERE vm_name = '$esc_vm'
               AND chain_status NOT IN ('deleted')
             ORDER BY last_backup DESC;"
    fi
}

# Get storage growth per VM for --status --storage
# Arguments:
#   $1 - output_mode: pipe (default) or csv
# Returns: Per-VM storage summary (all history)
sqlite_query_storage_growth() {
    local output_mode="${1:-pipe}"

    [[ "$SQLITE_MODULE_AVAILABLE" -ne 1 ]] && return 1

    _sqlite_query_formatted "$output_mode" \
        "SELECT vb.vm_name,
                COALESCE(
                    (SELECT rotation_policy FROM vm_backups
                     WHERE vm_name = vb.vm_name AND status = 'success'
                     ORDER BY id DESC LIMIT 1), '') as policy,
                COUNT(*) as backups,
                COALESCE(AVG(CASE WHEN vb.backup_type = 'full' THEN vb.bytes_written END), 0) as avg_full,
                COALESCE(AVG(CASE WHEN vb.backup_type IN ('auto','inc') THEN vb.bytes_written END), 0) as avg_incr,
                SUM(vb.bytes_written) as total_written,
                COALESCE(
                    (SELECT chain_size_bytes FROM vm_backups
                     WHERE vm_name = vb.vm_name AND status = 'success' AND chain_size_bytes > 0
                     ORDER BY id DESC LIMIT 1), 0) as current_chain
         FROM vm_backups vb
         WHERE vb.status = 'success'
         GROUP BY vb.vm_name
         ORDER BY vb.vm_name;"
}

# Get per-VM storage trend data for --status --storage (104 Change C).
# Returns success-only rows with bytes>0, scoped to a single instance, with
# enough columns for the renderer to compute the trend symbol in shell:
#   vm_name | total_count | avg_full | avg_incr | last_written | last_size | last_5_avg | prev_5_avg
# `last_*` come from the most recent backup row for that VM.
# `last_5_avg` / `prev_5_avg` enable the §5.4 trend indicator with the 10-row
# minimum data guard (renderer prints `—` when total_count < 10).
# Arguments:
#   $1 - instance (default: CONFIG_INSTANCE or 'default')
#   $2 - output_mode: pipe (default) or csv
sqlite_query_storage_trends() {
    local instance="${1:-${CONFIG_INSTANCE:-default}}"
    local output_mode="${2:-pipe}"
    local esc_instance="${instance//\'/\'\'}"

    [[ "$SQLITE_MODULE_AVAILABLE" -ne 1 ]] && return 1

    _sqlite_query_formatted "$output_mode" \
        "WITH ranked AS (
             SELECT vb.vm_name,
                    vb.backup_type,
                    vb.bytes_written,
                    s.start_time,
                    ROW_NUMBER() OVER (PARTITION BY vb.vm_name ORDER BY vb.id DESC) AS rn,
                    COUNT(*)     OVER (PARTITION BY vb.vm_name) AS row_count
             FROM vm_backups vb
             JOIN sessions s ON s.id = vb.session_id
             WHERE vb.status = 'success'
               AND vb.bytes_written > 0
               AND s.instance = '$esc_instance'
         )
         SELECT vm_name,
                MAX(row_count)                                                          AS total_count,
                COALESCE(AVG(CASE WHEN backup_type = 'full'           THEN bytes_written END), 0) AS avg_full,
                COALESCE(AVG(CASE WHEN backup_type IN ('auto','inc')  THEN bytes_written END), 0) AS avg_incr,
                MAX(CASE WHEN rn = 1 THEN start_time    END)                            AS last_written,
                MAX(CASE WHEN rn = 1 THEN bytes_written END)                            AS last_size,
                COALESCE(AVG(CASE WHEN rn <= 5            THEN bytes_written END), 0)   AS last_5_avg,
                COALESCE(AVG(CASE WHEN rn >  5 AND rn <= 10 THEN bytes_written END), 0) AS prev_5_avg
         FROM ranked
         GROUP BY vm_name
         ORDER BY vm_name;"
}

# Get destination-level storage summary for --status --storage footer.
# Returns one row (pipe or CSV), all numeric values raw bytes:
#   sample_count | oldest_time | newest_time | oldest_used | newest_used | newest_free | newest_total | written_7d | written_30d
# `sample_count` is the number of v2.1+ sessions in the projection window.
# Renderer uses (newest_used - oldest_used) / (newest_time - oldest_time) for
# the slope; <7 samples renders "(insufficient history)" per §5.2.
# Arguments:
#   $1 - instance (default: CONFIG_INSTANCE or 'default')
#   $2 - window_size: how many recent v2.1+ sessions to include (default: 30)
#   $3 - output_mode: pipe (default) or csv
sqlite_query_storage_destination_summary() {
    local instance="${1:-${CONFIG_INSTANCE:-default}}"
    local window="${2:-30}"
    local output_mode="${3:-pipe}"
    local esc_instance="${instance//\'/\'\'}"
    # Defensive: window must be a positive integer (default 30 if not)
    [[ "$window" =~ ^[1-9][0-9]*$ ]] || window=30

    [[ "$SQLITE_MODULE_AVAILABLE" -ne 1 ]] && return 1

    _sqlite_query_formatted "$output_mode" \
        "WITH win AS (
             SELECT id, start_time, disk_free_bytes, disk_total_bytes,
                    (disk_total_bytes - disk_free_bytes) AS used_bytes
             FROM sessions
             WHERE instance = '$esc_instance'
               AND status   = 'success'
               AND disk_total_bytes > 0
             ORDER BY id DESC
             LIMIT $window
         )
         SELECT
             (SELECT COUNT(*)   FROM win)                                  AS sample_count,
             (SELECT MIN(start_time) FROM win)                             AS oldest_time,
             (SELECT MAX(start_time) FROM win)                             AS newest_time,
             (SELECT used_bytes FROM win ORDER BY start_time ASC  LIMIT 1) AS oldest_used,
             (SELECT used_bytes FROM win ORDER BY start_time DESC LIMIT 1) AS newest_used,
             (SELECT disk_free_bytes  FROM win ORDER BY start_time DESC LIMIT 1) AS newest_free,
             (SELECT disk_total_bytes FROM win ORDER BY start_time DESC LIMIT 1) AS newest_total,
             COALESCE((SELECT SUM(bytes_total) FROM sessions
                       WHERE instance = '$esc_instance' AND status = 'success'
                         AND start_time > datetime('now','-7 days')),  0) AS written_7d,
             COALESCE((SELECT SUM(bytes_total) FROM sessions
                       WHERE instance = '$esc_instance' AND status = 'success'
                         AND start_time > datetime('now','-30 days')), 0) AS written_30d;"
}

# Get policy summary per VM for --status --policies
# Arguments:
#   $1 - output_mode: pipe (default) or csv
# Returns: Per-VM chain/orphan counts from chain_health
sqlite_query_policy_summary() {
    local output_mode="${1:-pipe}"

    [[ "$SQLITE_MODULE_AVAILABLE" -ne 1 ]] && return 1

    _sqlite_query_formatted "$output_mode" \
        "SELECT ch.vm_name,
                SUM(CASE WHEN ch.chain_status IN ('active','archived') THEN 1 ELSE 0 END) as chains,
                SUM(CASE WHEN ch.chain_status IN ('active','archived')
                          AND ch.rotation_policy != COALESCE(
                              (SELECT rotation_policy FROM vm_backups
                               WHERE vm_name = ch.vm_name AND status = 'success'
                               ORDER BY id DESC LIMIT 1), '')
                     THEN 1 ELSE 0 END) as orphans,
                MIN(CASE WHEN ch.chain_status IN ('active','archived') THEN ch.first_backup END) as oldest_backup
         FROM chain_health ch
         WHERE ch.chain_status NOT IN ('deleted','purged')
         GROUP BY ch.vm_name
         ORDER BY ch.vm_name;"
}

# Phase 8 (UNI-902b): Get recent restore_sessions rows for --status --restores.
# Mirrors sqlite_query_recent_failures shape.
# Arguments:
#   $1 - days (default 7)
#   $2 - vm_name (optional; empty = all VMs)
#   $3 - output_mode: pipe (default) or csv
# Returns: Restore session rows in stable column order matching surface-9
#          baseline: start_time, end_time, vm_name, restore_mode, status,
#          exit_code, dry_run, duration_sec, target_path
sqlite_query_recent_restores() {
    local days="${1:-7}"
    local vm_name="${2:-}"
    local output_mode="${3:-pipe}"
    # FF-177: reject a non-integer days (e.g. a '7d' typo) before it splices
    # into datetime('now','-$days days') and yields a silently empty report.
    [[ "$days" =~ ^[1-9][0-9]*$ ]] || days=7

    [[ "$SQLITE_MODULE_AVAILABLE" -ne 1 ]] && return 1

    local vm_filter=""
    if [[ -n "$vm_name" ]]; then
        local esc_vm="${vm_name//\'/\'\'}"
        vm_filter="AND vm_name = '$esc_vm'"
    fi

    _sqlite_query_formatted "$output_mode" \
        "SELECT start_time,
                COALESCE(end_time, '') AS end_time,
                vm_name,
                COALESCE(restore_mode, '') AS restore_mode,
                status,
                COALESCE(exit_code, '') AS exit_code,
                dry_run,
                COALESCE(duration_sec, 0) AS duration_sec,
                COALESCE(target_path, '') AS target_path
         FROM restore_sessions
         WHERE start_time >= datetime('now', '-$days days')
           $vm_filter
         ORDER BY start_time DESC;"
}

# OBS-27: the end time of the newest restore of a VM that finished (status
# success), was real (not a dry run) and ended after a given moment, for
# prepare_backup_directory (vmbackup.sh): a restored VM's first backup finds
# no QEMU checkpoints, and that is expected after a restore.
# Arguments:
#   $1 - vm_name
#   $2 - the moment, in seconds since 1970 (the VM's last backup)
# Returns: the restore's end_time as stored (UTC, 'YYYY-MM-DD HH:MM:SS'), or
#          nothing when there is no such restore; 1 when an argument is not
#          usable or the catalogue is not available
sqlite_query_restore_after() {
    local vm_name="${1:-}"
    local after="${2:-}"
    [[ -n "$vm_name" && "$after" =~ ^[0-9]+$ ]] || return 1
    [[ "${SQLITE_MODULE_AVAILABLE:-0}" -eq 1 ]] || return 1

    _sqro "${SQLITE_DB_PATH:-}" \
        "SELECT end_time FROM restore_sessions
         WHERE vm_name = '$(_sql_escape "$vm_name")'
           AND status = 'success' AND dry_run = 0 AND end_time IS NOT NULL
           AND CAST(strftime('%s', end_time) AS INTEGER) > $after
         ORDER BY end_time DESC LIMIT 1;"
}

# Get all VM backup records for a session
# Arguments:
#   $1 - session_id (default: current session)
# Returns: Pipe-delimited rows:
#   vm_name|vm_status|os_type|backup_type|backup_method|status|bytes_written|
#   chain_size_bytes|total_dir_bytes|restore_points|restore_points_before|
#   duration_sec|error_code|error_message|event_type|event_detail|
#   qemu_agent|vm_paused|chain_archived|rotation_policy
sqlite_query_session_vm_backups() {
    local session_id="${1:-$SQLITE_CURRENT_SESSION_ID}"
    # FF-177: numeric-only session_id (rejects empty and non-integer) before it
    # splices into "WHERE session_id = $session_id".
    [[ "$session_id" =~ ^[0-9]+$ ]] || return 1

    if [[ "$SQLITE_MODULE_AVAILABLE" -ne 1 ]] || [[ -z "$session_id" ]]; then
        return 1
    fi

    _sqro -separator '|' "$SQLITE_DB_PATH" << SQL_EOF
SELECT vm_name, vm_status, os_type, backup_type, backup_method,
       status, bytes_written, chain_size_bytes, total_dir_bytes,
       restore_points, restore_points_before, duration_sec,
       COALESCE(error_code,''), COALESCE(error_message,''),
       COALESCE(event_type,''), COALESCE(event_detail,''),
       qemu_agent, vm_paused, chain_archived,
       COALESCE(rotation_policy,'')
FROM vm_backups
WHERE session_id = $session_id
ORDER BY
  CASE status
    WHEN 'success' THEN 1
    WHEN 'failed'  THEN 2
    WHEN 'skipped' THEN 3
    WHEN 'excluded' THEN 4
    ELSE 5
  END,
  vm_name;
SQL_EOF
}

# Get replication runs for a session
# Arguments:
#   $1 - session_id (default: current session)
# Returns: Pipe-delimited rows:
#   endpoint_name|endpoint_type|transport|status|bytes_transferred|
#   files_transferred|duration_sec|destination|error_message
sqlite_query_session_replication() {
    local session_id="${1:-$SQLITE_CURRENT_SESSION_ID}"
    # FF-177: numeric-only session_id (rejects empty and non-integer) before it
    # splices into "WHERE session_id = $session_id".
    [[ "$session_id" =~ ^[0-9]+$ ]] || return 1

    if [[ "$SQLITE_MODULE_AVAILABLE" -ne 1 ]] || [[ -z "$session_id" ]]; then
        return 1
    fi

    _sqro -separator '|' "$SQLITE_DB_PATH" << SQL_EOF
SELECT endpoint_name, endpoint_type, transport,
       status, bytes_transferred, files_transferred,
       duration_sec, COALESCE(destination,''),
       COALESCE(error_message,'')
FROM replication_runs
WHERE session_id = $session_id
ORDER BY endpoint_type, endpoint_name;
SQL_EOF
}

# Get session summary counts (single row)
# Arguments:
#   $1 - session_id (default: current session)
# Returns: Pipe-delimited single row:
#   vms_total|vms_success|vms_failed|vms_skipped|vms_excluded|bytes_total|
#   status|session_type
sqlite_query_session_summary() {
    local session_id="${1:-$SQLITE_CURRENT_SESSION_ID}"
    # FF-177: numeric-only session_id (rejects empty and non-integer) before it
    # splices into "WHERE id = $session_id".
    [[ "$session_id" =~ ^[0-9]+$ ]] || return 1

    if [[ "$SQLITE_MODULE_AVAILABLE" -ne 1 ]] || [[ -z "$session_id" ]]; then
        return 1
    fi

    _sqro -separator '|' "$SQLITE_DB_PATH" << SQL_EOF
SELECT COALESCE(vms_total,0), COALESCE(vms_success,0),
       COALESCE(vms_failed,0), COALESCE(vms_skipped,0),
       COALESCE(vms_excluded,0), COALESCE(bytes_total,0),
       COALESCE(status,'unknown'),
       COALESCE(session_type,'standard')
FROM sessions
WHERE id = $session_id;
SQL_EOF
}

# Count a session's per-VM records by status (single row). The sessions row
# holds these numbers only once the session is finalised; the per-VM records
# hold them at any moment of a run, and they are what the email body's
# summary shows.
# Arguments:
#   $1 - session_id (default: current session)
# Returns: Pipe-delimited single row:
#   vms_total|vms_success|vms_failed|vms_skipped|vms_excluded|bytes_written
#   (vms_failed counts status 'failed' and 'error'; vms_total is the sum of
#   the four counts; a session with no per-VM record prints 0|0|0|0|0|0)
sqlite_query_session_vm_counts() {
    local session_id="${1:-${SQLITE_CURRENT_SESSION_ID:-}}"
    # FF-177: numeric-only session_id (rejects empty and non-integer) before it
    # splices into "WHERE session_id = $session_id".
    [[ "$session_id" =~ ^[0-9]+$ ]] || return 1

    if [[ "${SQLITE_MODULE_AVAILABLE:-0}" -ne 1 ]]; then
        return 1
    fi

    _sqro -separator '|' "${SQLITE_DB_PATH:-}" << SQL_EOF
SELECT COALESCE(SUM(CASE WHEN status IN ('success','failed','error','skipped','excluded') THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN status = 'success' THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN status IN ('failed','error') THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN status = 'skipped' THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN status = 'excluded' THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(bytes_written), 0)
FROM vm_backups
WHERE session_id = $session_id;
SQL_EOF
}

# Check if database is available and initialized
sqlite_is_available() {
    [[ "$SQLITE_MODULE_AVAILABLE" -eq 1 ]]
}

# Get the last rotation policy used for a VM
# Arguments:
#   $1 - vm_name
# Returns: rotation_policy on stdout (e.g., 'daily', 'monthly'), empty if no history
sqlite_get_last_rotation_policy() {
    local vm_name="$1"
    
    if [[ "$SQLITE_MODULE_AVAILABLE" -ne 1 ]]; then
        return 1
    fi
    
    local esc_vm_name="${vm_name//\'/\'\'}"
    _sqro "$SQLITE_DB_PATH" \
        "SELECT rotation_policy FROM vm_backups 
         WHERE vm_name = '$esc_vm_name' 
           AND status = 'success'
           AND rotation_policy IS NOT NULL 
           AND rotation_policy != ''
         ORDER BY id DESC LIMIT 1;" 2>/dev/null
}

# Get the rotation policy of a VM's latest EARLIER run within one config
# instance, of any status; whether there is such a run; and whether the
# calling run's own 'excluded' row is written (144/N1: a flip to never is
# recorded once per transition).
# Arguments:
#   $1 - vm_name
#   $2 - instance: the calling run's config instance, as sessions.instance
#        records it ("${CONFIG_INSTANCE:-default}")
#   $3 - session_id (optional, numeric): the calling run's catalogue session
# Returns: one line "<own>|<found>|<policy>" on stdout:
#   own    - 1 when $3 is given and the VM has a vm_backups row of that session
#            with status 'excluded' (the run's own exclusion row), else 0
#   found  - 1 when the VM has a vm_backups row older than the own row (any
#            row when own=0) that belongs to instance $2, else 0 (ABSENT: the
#            instance has no earlier run of the VM). A row whose session is
#            recorded under ANOTHER instance is skipped; a row with no
#            sessions row counts as $2's, so a catalogue one instance writes
#            reads exactly as if unscoped. sqlite_get_vm_accumulate_flip's X
#            counts the complement (the VM's rows recorded under another
#            instance) by the same rule; change the two together
#   policy - that row's rotation_policy: '' when it recorded none (NULL or
#            empty), and '' when found=0 -- read found to tell them apart
#   rc 1 when the database is unavailable, $2 is empty or $3 is not numeric;
#   non-zero when the query fails.
sqlite_get_last_run_rotation_policy() {
    local vm_name="${1:-}"
    local instance="${2:-}"
    local session_id="${3:-}"

    if [[ "${SQLITE_MODULE_AVAILABLE:-0}" -ne 1 ]]; then
        return 1
    fi
    [[ -n "$instance" ]] || return 1
    # FF-177 idiom: the session id splices into SQL -- numeric only, or NULL.
    local sid="NULL"
    if [[ -n "$session_id" ]]; then
        [[ "$session_id" =~ ^[0-9]+$ ]] || return 1
        sid="$session_id"
    fi

    local esc_vm_name="${vm_name//\'/\'\'}"
    local esc_instance="${instance//\'/\'\'}"
    _sqro "${SQLITE_DB_PATH:-}" \
        "SELECT CASE WHEN o.own_id IS NULL THEN '0|' ELSE '1|' END
                || COALESCE((SELECT '1|' || COALESCE(p.rotation_policy, '')
                             FROM vm_backups p
                             WHERE p.vm_name = '$esc_vm_name'
                               AND (o.own_id IS NULL OR p.id < o.own_id)
                               AND NOT EXISTS (SELECT 1 FROM sessions s
                                               WHERE s.id = p.session_id
                                                 AND s.instance <> '$esc_instance')
                             ORDER BY p.id DESC LIMIT 1), '0|')
         FROM (SELECT (SELECT v.id FROM vm_backups v
                       WHERE v.vm_name = '$esc_vm_name'
                         AND v.session_id = $sid
                         AND v.status = 'excluded'
                       ORDER BY v.id DESC LIMIT 1) AS own_id) AS o;" 2>/dev/null
}

# Get database path
sqlite_get_db_path() {
    echo "$SQLITE_DB_PATH"
}

# Get schema version from database
sqlite_get_schema_version() {
    if [[ "$SQLITE_MODULE_AVAILABLE" -ne 1 ]]; then
        return 1
    fi
    
    _sqro "$SQLITE_DB_PATH" \
        "SELECT value FROM schema_info WHERE key='version';" 2>/dev/null
}

# Get all chains marked for deletion
# Arguments: none
# Returns: Tab-separated lines: vm_name \t period_id \t marked_at \t marked_by
sqlite_get_marked_chains() {
    [[ "$SQLITE_MODULE_AVAILABLE" -ne 1 ]] && return 1

    _sqro -separator $'\t' "$SQLITE_DB_PATH" \
        "SELECT vm_name, period_id, marked_at, marked_by FROM chain_health
         WHERE chain_status = 'marked' ORDER BY marked_at;" 2>/dev/null
}

# Check if any backup session is currently running
# Used as a safety gate for destructive TUI operations (Tier 3 sweeps, bulk deletes)
# Returns: 0 if a session IS active (caller should NOT proceed), 1 if safe
# Output:  prints running session count to stdout
sqlite_is_session_active() {
    # Fail CLOSED: this gates destructive ops (bulk deletes / Tier-3 sweeps).
    # If the catalogue is unavailable or the COUNT query errors we cannot prove
    # the store is idle, so report "at least one session may be active": stdout
    # '1' (a nonzero integer, honoring the documented stdout contract for
    # numeric consumers) and rc 0 (caller must NOT proceed). AMENDED E18.
    if [[ "${SQLITE_MODULE_AVAILABLE:-0}" -ne 1 ]]; then
        echo "1"
        return 0
    fi

    local running_count _rc_q
    running_count=$(_sqro "$SQLITE_DB_PATH" \
        "SELECT COUNT(*) FROM sessions WHERE status = 'running';" 2>/dev/null)
    _rc_q=$?

    if [[ $_rc_q -ne 0 ]] || ! [[ "$running_count" =~ ^[0-9]+$ ]]; then
        echo "1"
        return 0
    fi

    if [[ "$running_count" -gt 0 ]]; then
        echo "$running_count"
        return 0
    fi
    echo "0"
    return 1
}

# Arguments:
#   $1 - vm_name
# Returns: JSON array of restorable chains
sqlite_get_restorable_chains() {
    local vm_name="$1"
    
    [[ "$SQLITE_MODULE_AVAILABLE" -ne 1 ]] && { echo "[]"; return 1; }
    
    local esc_vm
    esc_vm=$(_sql_escape "$vm_name")
    
    _sqro "$SQLITE_DB_PATH" << SQL_EOF
SELECT json_group_array(json_object(
    'vm_name', vm_name, 'period_id', period_id, 'chain_location', chain_location,
    'chain_status', chain_status, 'restorable_count', restorable_count,
    'total_checkpoints', total_checkpoints, 'broken_at', broken_at,
    'first_backup', first_backup, 'last_backup', last_backup
)) FROM (
    SELECT * FROM chain_health
    WHERE vm_name = '$esc_vm'
      AND chain_status IN ('active', 'archived', 'broken')
      AND restorable_count > 0
    ORDER BY updated_at DESC
);
SQL_EOF
}

# Get chain health summary for all VMs
# Returns: formatted table
sqlite_chain_health_summary() {
    [[ "$SQLITE_MODULE_AVAILABLE" -ne 1 ]] && return 1
    
    _sqro -header -column "$SQLITE_DB_PATH" << 'SQL_EOF'
SELECT 
    vm_name,
    COUNT(*) as total_chains,
    SUM(CASE WHEN chain_status = 'active' THEN 1 ELSE 0 END) as active,
    SUM(CASE WHEN chain_status = 'archived' THEN 1 ELSE 0 END) as archived,
    SUM(CASE WHEN chain_status = 'broken' THEN 1 ELSE 0 END) as broken,
    SUM(CASE WHEN chain_status = 'marked' THEN 1 ELSE 0 END) as marked,
    SUM(restorable_count) as total_restore_points
FROM chain_health
WHERE chain_status NOT IN ('deleted', 'purged')
GROUP BY vm_name
ORDER BY vm_name;
SQL_EOF
}

# Query the setting_value for a given setting_name from the previous session
# with the same config instance. Used for config change detection.
#
# Arguments:
#   $1 - setting_name to look up
# Returns: previous value on stdout (empty if no previous session or setting
#          not found); rc 2 on a sqlite3 query failure (FF-90 fail-closed)
sqlite_query_previous_config_value() {
    local setting_name="$1"
    
    [[ "$SQLITE_MODULE_AVAILABLE" -ne 1 ]] && return 1
    [[ -z "$SQLITE_CURRENT_SESSION_ID" ]] && return 1
    
    # Get current instance from the sessions table
    local current_instance
    current_instance=$(_sqro "$SQLITE_DB_PATH" 2>/dev/null \
        "SELECT instance FROM sessions WHERE id = $SQLITE_CURRENT_SESSION_ID LIMIT 1;")
    [[ -z "$current_instance" ]] && return 1
    
    # Query the most recent previous session with the same instance
    local prev_value
    prev_value=$(_sqro "$SQLITE_DB_PATH" 2>/dev/null << PREV_SQL
SELECT setting_value FROM config_events
WHERE setting_name = '$(_sql_escape "$setting_name")'
  AND session_id = (
    SELECT MAX(id) FROM sessions
    WHERE id < $SQLITE_CURRENT_SESSION_ID
      AND instance = '$(_sql_escape "$current_instance")'
  )
LIMIT 1;
PREV_SQL
)
    
    local _rc_prev=$?
    # FF-90 fail-closed: a query failure (rc 2, per this file's Phase-4
    # read-helper exit-code convention: 0 ok, 1 unavailable, 2 sqlite3 query
    # failure) must be distinguishable from 'setting absent' (rc 0, empty),
    # not silently read as a removed/absent setting.
    [[ $_rc_prev -ne 0 ]] && return 2
    echo "$prev_value"
    return 0
}

# Query all setting_names matching a prefix from the previous session
# with the same config instance. Used for removal detection.
#
# Arguments:
#   $1 - setting_name prefix (e.g. "LOCAL_DEST_" or "CLOUD_DEST_")
# Returns: newline-separated setting_names on stdout
sqlite_query_previous_config_settings() {
    local prefix="$1"
    
    [[ "$SQLITE_MODULE_AVAILABLE" -ne 1 ]] && return 1
    [[ -z "$SQLITE_CURRENT_SESSION_ID" ]] && return 1
    
    local current_instance
    current_instance=$(_sqro "$SQLITE_DB_PATH" 2>/dev/null \
        "SELECT instance FROM sessions WHERE id = $SQLITE_CURRENT_SESSION_ID LIMIT 1;")
    [[ -z "$current_instance" ]] && return 1
    
    # Escape the prefix's LIKE metachars, then append a literal '%' wildcard
    # (F-sql862 idiom). '_' in the real prefixes (LOCAL_DEST_ / CLOUD_DEST_) is
    # otherwise LIKE's single-char wildcard; over-match set is empty today,
    # defensive-by-consistency with the escaped reader below
    # (sqlite_get_last_successful_backup_at).
    _sqro "$SQLITE_DB_PATH" 2>/dev/null << PREV_SETTINGS_SQL
SELECT setting_name FROM config_events
WHERE setting_name LIKE REPLACE(REPLACE('$(_sql_escape "$prefix")','%','\%'),'_','\_') || '%' ESCAPE '\'
  AND event_type = 'config_loaded'
  AND session_id = (
    SELECT MAX(id) FROM sessions
    WHERE id < $SQLITE_CURRENT_SESSION_ID
      AND instance = '$(_sql_escape "$current_instance")'
  );
PREV_SETTINGS_SQL
    
    return 0
}

# =============================================================================
# Phase 4 commit 4a: typed retention/email read helpers
# -----------------------------------------------------------------------------
# These wrap the per-call sqlite3 invocations that previously lived inline in
# modules/retention_module.sh and modules/email_report_module.sh. Each takes
# an explicit db_path so callers that resolve VMBACKUP_DB / BACKUP_PATH per
# call don't have to mutate SQLITE_DB_PATH. Exit codes:
#   0 success, value on stdout
#   1 db_path missing or unreadable
#   2 sqlite3 query failure (stderr suppressed)
# sqlite_get_vm_archive_lifecycle_events and sqlite_get_vm_accumulate_flip
# return 1 only when db_path is empty or not an existing regular file (a
# directory included); a file that exists but is unreadable or is not a
# database fails their query and returns 2, so neither returns 1 for an
# existing but unreadable file.
# Every string argument is quoted through _sql_escape, so none needs
# validating first (sqlite_get_backup_vm_names_in_dir takes a raw directory
# path) - except sqlite_get_vm_accumulate_flip's 4th, a session id inlined
# unquoted: it must be digits or empty, and anything else returns 2 unread.
# =============================================================================

# Count chain_health rows for VM/period that are protected (purge_eligible=0).
# Args: $1 db_path, $2 vm_name, $3 period_id
sqlite_get_protected_chain_count() {
    local db_path="$1" vm="$2" period="$3"
    [[ -z "$db_path" || ! -f "$db_path" ]] && return 1
    local esc_vm esc_p out
    esc_vm=$(_sql_escape "$vm")
    esc_p=$(_sql_escape "$period")
    out=$(_sqro "$db_path" \
        "SELECT COUNT(*) FROM chain_health
         WHERE vm_name='$esc_vm' AND period_id='$esc_p'
         AND purge_eligible = 0;" 2>/dev/null) || return 2
    echo "${out:-0}"
}

# Last successful backup created_at (UTC bare) for VM+period.
# Args: $1 db_path, $2 vm_name, $3 period_id
sqlite_get_last_successful_backup_at() {
    local db_path="$1" vm="$2" period="$3"
    [[ -z "$db_path" || ! -f "$db_path" ]] && return 1
    local esc_vm esc_p out
    esc_vm=$(_sql_escape "$vm")
    esc_p=$(_sql_escape "$period")
    # Ends-with anchor on the bare period leaf (backup_path stores .../<vm>/<period>):
    # excludes same-prefix daily dirs so orphan-age reads THIS period's newest
    # backup, not a foreign daily's. NOT trailing '/%' (zero rows → every
    # period aged from the date in its name, not its newest backup). F-sql862.
    out=$(_sqro "$db_path" \
        "SELECT MAX(created_at) FROM vm_backups
         WHERE vm_name='$esc_vm'
         AND backup_path LIKE '%/' || REPLACE(REPLACE('$esc_p','%','\%'),'_','\_') ESCAPE '\'
         AND status='success';" 2>/dev/null) || return 2
    echo "$out"
}

# All tracked period_ids for VM in non-deleted/non-purged states (for
# reconcile pass 1).
# Args: $1 db_path, $2 vm_name
sqlite_get_tracked_periods() {
    local db_path="$1" vm="$2"
    [[ -z "$db_path" || ! -f "$db_path" ]] && return 1
    local esc_vm
    esc_vm=$(_sql_escape "$vm")
    _sqro "$db_path" \
        "SELECT period_id FROM chain_health
         WHERE vm_name='$esc_vm'
         AND chain_status IN ('active', 'archived', 'broken', 'marked');" 2>/dev/null \
        || return 2
}

# Count chain_health rows for VM+period (any status) — for reconcile pass 2
# "does the DB know about this period at all?" probe.
# Args: $1 db_path, $2 vm_name, $3 period_id
sqlite_chain_period_exists_count() {
    local db_path="$1" vm="$2" period="$3"
    [[ -z "$db_path" || ! -f "$db_path" ]] && return 1
    local esc_vm esc_p out
    esc_vm=$(_sql_escape "$vm")
    esc_p=$(_sql_escape "$period")
    out=$(_sqro "$db_path" \
        "SELECT COUNT(*) FROM chain_health
         WHERE vm_name='$esc_vm' AND period_id='$esc_p';" 2>/dev/null) || return 2
    echo "${out:-0}"
}

# Count chain_created events already recorded for a VM's chain (FF-130 dedup).
# post_backup_hook uses this to fire the chain_created lifecycle event exactly
# once per logical chain, keyed on chain_id (the canonical chain identity).
# Read-only SELECT — complies with the sqlite_ro.sh read-only contract.
# Args: $1 db_path, $2 vm_name, $3 chain_id
sqlite_get_chain_created_count() {
    local db_path="$1" vm="$2" chain="$3"
    [[ -z "$db_path" || ! -f "$db_path" ]] && return 1
    local esc_vm esc_chain out
    esc_vm=$(_sql_escape "$vm")
    esc_chain=$(_sql_escape "$chain")
    out=$(_sqro "$db_path" \
        "SELECT COUNT(*) FROM chain_events
         WHERE vm_name='$esc_vm' AND chain_id='$esc_chain'
         AND event_type='chain_created';" 2>/dev/null) || return 2
    echo "${out:-0}"
}

# Every ARCHIVE LIFECYCLE EVENT of a VM, in catalogue order (copilot/143 R1).
# An archive lifecycle event is a chain_events row with vm_name = <vm_name>
# (exact match), event_type 'chain_archived', 'chain_deleted' or
# 'chain_purged', and a non-empty chain_location. An accumulate archiving
# (vmbackup.sh archive_existing_checkpoint_chain) records a 'chain_archived'
# one carrying the archiving session's session_id and the exact archive path
# when its catalogue write succeeds (the write is best-effort: an archiving
# whose write failed leaves its chain without an event, so the accumulate
# archive pass keeps that chain as unestablished); a removal is recorded as
# 'chain_deleted' / 'chain_purged'. So the ORDER of a
# VM's archived chains is read here, never from directory names (a name is a
# label, not proof); and since an archive takes the first free
# chain-<date>[.N] name, a later archiving can reuse a removed chain's path -
# the removal records at that path tell the two apart. chain_id is not unique
# across the table; the path is the key. Reads the local catalogue only -
# never a replica or any remote.
# Args: $1 db_path, $2 vm_name
# Prints: one line per event, <id>|<session_id>|<event_type>|<chain_location>
#   (the row id; its session_id, an empty field when NULL; its event_type; its
#   chain_location verbatim), ordered by session_id ascending (NULL first),
#   then id ascending. chain_location is the LAST field, so a '|' inside it
#   stays in that field for a reader that splits off only the first three
#   separators, as the accumulate archive pass does. Removal writers may
#   record a relative chain_location ('.archives/<name>', '.'); it prints as
#   stored.
# Returns: 0 with the lines (nothing when the VM has none); 1 db_path empty or
#   not an existing file; 2 the query failed (not a database, no chain_events
#   table). Both non-zero returns print nothing, so "could not read" is never
#   confused with "no events".
# One sqlite3 invocation per call. Output is captured, then printed only on
# success (a failing query cannot leak partial rows), and the output shape is
# pinned on the command line (list mode, no header, '|' separator, empty NULL
# text), overriding those settings in a ~/.sqliterc. Other ~/.sqliterc
# settings - .echo, .timer, .eqp, .changes, a custom row separator - can still
# add or reshape lines.
sqlite_get_vm_archive_lifecycle_events() {
    local db_path="${1:-}" vm="${2:-}"
    [[ -z "$db_path" || ! -f "$db_path" ]] && return 1
    local esc_vm="" out=""
    esc_vm=$(_sql_escape "$vm")
    out=$(_sqro -list -noheader -separator '|' -nullvalue '' "$db_path" \
        "SELECT id, session_id, event_type, chain_location FROM chain_events
         WHERE vm_name = '$esc_vm'
         AND event_type IN ('chain_archived', 'chain_deleted', 'chain_purged')
         AND chain_location IS NOT NULL AND chain_location <> ''
         ORDER BY session_id ASC, id ASC;" 2>/dev/null) || return 2
    [[ -z "$out" ]] || printf '%s\n' "$out"
    return 0
}

# The catalogue's record of the flip that stranded a VM's accumulate chain
# (copilot/146 F1), for the stranded-accumulate pass (_stranded_accum_pass,
# modules/retention_module.sh). In ONE query, so every field comes from one
# snapshot, it reads:
#  - the two records of that change that different paths write: the
#    vm_backups row the change is dated from (K, below), and the
#    policy_change record in config_events that K's run wrote (R);
#  - whether any of the VM's vm_backups rows belongs to another config
#    instance.
# The VM is matched by its exact name (=, safely quoted: a name holding a
# quote, spaces or glob characters matches only itself). Reads the local
# catalogue only, and no replication table.
#   A = the VM's vm_backups row with the highest id among those whose
#       rotation_policy is exactly 'accumulate' (any status);
#   C = the VM's vm_backups row with the lowest id greater than A's (any
#       status): the row where the recorded policy changes from accumulate;
#   B = only when C's rotation_policy is daily, weekly, monthly or never:
#       the VM's vm_backups row with the lowest id greater than A's among
#       those with status 'success' - its first successful backup after A;
#   N = only when C's rotation_policy is one of those and there is no B:
#       the VM's vm_backups row with the lowest id greater than A's among
#       those with status 'excluded' and rotation_policy 'never' that no
#       row of the VM with a greater id and rotation_policy daily, weekly or
#       monthly follows - the first exclusion of its latest stretch on never;
#   K = the row the change is dated from: B, else N, else C;
#   R = the VM's config_events row with the lowest id among those with
#       event_type 'policy_change', setting_name 'rotation_policy',
#       previous_value 'accumulate', setting_value equal to K's
#       rotation_policy and session_id equal to K's session_id: the same
#       change, recorded by the other path in the same run. It is read only
#       when K is N, or K is B and B is C or B's rotation_policy is daily,
#       weekly or monthly - never when K is C for want of B and N. When K
#       is N, it is withheld if a config_events row of the VM with
#       event_type 'policy_change', setting_name 'rotation_policy',
#       previous_value 'accumulate', setting_value daily, weekly or monthly,
#       an id greater than R's and session_id equal to $4 exists: a move
#       back from never recorded by the running session.
# A, C, B, N, K and R are read across the whole catalogue, not scoped to one
# instance. The query picks K and reads or withholds R as above; the caller
# decides whether the fields establish the flip (K's policy one of daily,
# weekly, monthly, never; R present; no later change back to accumulate; the
# times; no row of another instance).
# Args: $1 db_path, $2 vm_name,
#       $3 instance: the running config instance as sessions.instance records
#          it ("${CONFIG_INSTANCE:-default}"); an empty one reads as
#          'default', as sqlite_session_start records it
#       $4 the RUNNING SESSION: the id (digits) of the catalogue session the
#          calling run writes its own rows to; empty (the default) for none
# Prints: exactly one line of ten '|'-separated fields, NULL as an empty field:
#   <A id>|<A created_at>|<K id>|<K session_id>|<K rotation_policy>|<R id>|<R timestamp>|<L>|<S>|<X>
#   (K's fields are empty without A, and R's without K.)
#   L = the number of the VM's config_events rows with event_type
#       'policy_change', setting_name 'rotation_policy', setting_value
#       'accumulate' and an id greater than R's (0 without R);
#   S = the number of the VM's vm_backups rows with status 'success' and an
#       id greater than A's (0 without A);
#   X = the number of the VM's vm_backups rows (any id, any status) whose
#       session is recorded in sessions under an instance other than $3. A
#       row with no sessions row counts as $3's, as in
#       sqlite_get_last_run_rotation_policy.
#   A text field holding '|' or a line break prints as stored, so the caller
#   takes anything but one line of ten fields as unreadable.
# Returns: 0 with the line; 1 when db_path is empty or not an existing file;
#   2 when $4 is neither empty nor digits (nothing is read), or when the
#   query failed (not a database, a table or column missing).
#   Neither non-zero return prints anything, so "could not read" is never
#   taken for "no rows".
#   One sqlite3 invocation per call, through _sqro (PRAGMA query_only). As in
#   sqlite_get_vm_archive_lifecycle_events, the output is captured and printed
#   only on success, and its shape is pinned on the command line (list mode,
#   no header, '|' separator, empty NULL text).
sqlite_get_vm_accumulate_flip() {
    local db_path="${1:-}" vm="${2:-}" inst="${3:-default}" run_sess="${4:-}"
    [[ -z "$db_path" || ! -f "$db_path" ]] && return 1
    # $4: the RUNNING SESSION (copilot/152) - digits, or empty for none;
    # anything else is refused unread
    [[ -z "$run_sess" || "$run_sess" =~ ^[0-9]+$ ]] || return 2
    # run_sql is $4, inlined unquoted, or NULL when there is no running
    # session; r's "e.session_id = $run_sql" then reads "= NULL", which
    # matches no row: keep it '=', never IS, which would match the
    # config_events rows whose session_id is NULL.
    local run_sql="NULL"
    [[ -n "$run_sess" ]] && run_sql="$run_sess"
    local esc_vm="" esc_inst="" out=""
    esc_vm=$(_sql_escape "$vm")
    esc_inst=$(_sql_escape "$inst")
    out=$(_sqro -list -noheader -separator '|' -nullvalue '' "$db_path" \
        "WITH a AS (SELECT id, created_at FROM vm_backups
                    WHERE vm_name = '$esc_vm' AND rotation_policy = 'accumulate'
                    ORDER BY id DESC LIMIT 1),
              c AS (SELECT v.id, v.session_id, v.rotation_policy FROM vm_backups v, a
                    WHERE v.vm_name = '$esc_vm' AND v.id > a.id
                    ORDER BY v.id ASC LIMIT 1),
              b AS (SELECT v.id, v.session_id, v.rotation_policy FROM vm_backups v, a, c
                    WHERE c.rotation_policy IN ('daily', 'weekly', 'monthly', 'never')
                      AND v.vm_name = '$esc_vm' AND v.id > a.id AND v.status = 'success'
                    ORDER BY v.id ASC LIMIT 1),
              n AS (SELECT v.id, v.session_id, v.rotation_policy FROM vm_backups v, a, c
                    WHERE c.rotation_policy IN ('daily', 'weekly', 'monthly', 'never')
                      AND NOT EXISTS (SELECT 1 FROM b)
                      AND v.vm_name = '$esc_vm' AND v.id > a.id
                      AND v.status = 'excluded' AND v.rotation_policy = 'never'
                      AND NOT EXISTS (SELECT 1 FROM vm_backups w
                                      WHERE w.vm_name = '$esc_vm' AND w.id > v.id
                                        AND w.rotation_policy IN ('daily', 'weekly', 'monthly'))
                    ORDER BY v.id ASC LIMIT 1),
              k(id, session_id, rotation_policy, dated, never_row) AS (
                    SELECT b.id, b.session_id, b.rotation_policy,
                           (b.id = c.id OR b.rotation_policy IN ('daily', 'weekly', 'monthly')), 0
                    FROM b, c
                    UNION ALL
                    SELECT n.id, n.session_id, n.rotation_policy, 1, 1 FROM n
                    UNION ALL
                    SELECT c.id, c.session_id, c.rotation_policy, 0, 0 FROM c
                    WHERE NOT EXISTS (SELECT 1 FROM b) AND NOT EXISTS (SELECT 1 FROM n)),
              rk AS (SELECT e.id, e.timestamp FROM config_events e, k
                     WHERE k.dated = 1
                       AND e.vm_name = '$esc_vm' AND e.event_type = 'policy_change'
                       AND e.setting_name = 'rotation_policy'
                       AND e.previous_value = 'accumulate'
                       AND e.setting_value = k.rotation_policy
                       AND e.session_id = k.session_id
                     ORDER BY e.id ASC LIMIT 1),
              r AS (SELECT rk.id, rk.timestamp FROM rk, k
                    WHERE k.never_row = 0
                       OR NOT EXISTS (SELECT 1 FROM config_events e
                                      WHERE e.vm_name = '$esc_vm' AND e.event_type = 'policy_change'
                                        AND e.setting_name = 'rotation_policy'
                                        AND e.previous_value = 'accumulate'
                                        AND e.setting_value IN ('daily', 'weekly', 'monthly')
                                        AND e.id > rk.id
                                        AND e.session_id = $run_sql))
         SELECT (SELECT id FROM a), (SELECT created_at FROM a),
                (SELECT id FROM k), (SELECT session_id FROM k), (SELECT rotation_policy FROM k),
                (SELECT id FROM r), (SELECT timestamp FROM r),
                (SELECT COUNT(*) FROM config_events e, r
                  WHERE e.vm_name = '$esc_vm' AND e.event_type = 'policy_change'
                    AND e.setting_name = 'rotation_policy'
                    AND e.setting_value = 'accumulate' AND e.id > r.id),
                (SELECT COUNT(*) FROM vm_backups v, a
                  WHERE v.vm_name = '$esc_vm' AND v.status = 'success' AND v.id > a.id),
                (SELECT COUNT(*) FROM vm_backups v
                  WHERE v.vm_name = '$esc_vm'
                    AND EXISTS (SELECT 1 FROM sessions s
                                WHERE s.id = v.session_id
                                  AND s.instance <> '$esc_inst'));" 2>/dev/null) || return 2
    printf '%s\n' "$out"
    return 0
}

# Every OPEN absence record of the stranded-directory sweep (145/T1). A record
# is the config_events rows with setting_name 'backup_dir' and event_type
# 'backup_dir_absent' (opens) or 'backup_dir_cleared' (closes) for one
# setting_value - a backup directory's path; it is OPEN when its latest such
# row (highest id) is 'backup_dir_absent'.
# Args: $1 db_path
# Prints: one line per open record, ordered by that row's id:
#   <hex(setting_value)>|<hex(vm_name)>|<hex(applied_to)>|<timestamp>
#   path, VM name and applied_to hex-encoded (sqlite hex(): the stored bytes,
#   uppercase; empty for NULL) so no byte of any of them can split or join a
#   line; timestamp as stored, and always the last field. applied_to is
#   'own_entries' on a record opened by a version that also counts down what
#   vmbackup wrote at the top level of the directory (155); the sweep takes a
#   record with any other value, the empty one earlier versions wrote
#   included, for an earlier version's.
# Returns: 0 with the lines (nothing when none is open); 1 db_path empty or not
#   an existing file; 2 the query failed. Output is printed only on success.
sqlite_get_open_backup_dir_records() {
    local db_path="${1:-}" out=""
    [[ -z "$db_path" || ! -f "$db_path" ]] && return 1
    out=$(_sqro -list -noheader -nullvalue '' "$db_path" \
        "SELECT hex(COALESCE(c.setting_value, '')) || '|' || hex(COALESCE(c.vm_name, ''))
                || '|' || hex(COALESCE(c.applied_to, '')) || '|' || COALESCE(c.timestamp, '')
         FROM config_events c
         WHERE c.id IN (SELECT MAX(l.id) FROM config_events l
                        WHERE l.setting_name = 'backup_dir'
                          AND l.event_type IN ('backup_dir_absent', 'backup_dir_cleared')
                        GROUP BY l.setting_value)
           AND c.event_type = 'backup_dir_absent'
         ORDER BY c.id;" 2>/dev/null) || return 2
    [[ -z "$out" ]] || printf '%s\n' "$out"
    return 0
}

# The VM names the catalogue's backup records give for one directory (145/T1):
# the distinct vm_name of every vm_backups row whose backup_path lies inside
# <dir_path> - begins with <dir_path> followed by '/'.
# Args: $1 db_path, $2 dir_path (the directory's path, no trailing slash)
# Prints: one line per distinct name, 'x' followed by hex(vm_name) (sqlite
#   hex(), uppercase; 'x' alone for an empty or NULL name), so any byte of a
#   name is carried intact; sorted.
# Returns: 0 with the lines (nothing when no row lies inside); 1 db_path empty
#   or not an existing file, or dir_path empty; 2 the query failed. Output is
#   printed only on success.
sqlite_get_backup_vm_names_in_dir() {
    local db_path="${1:-}" dir_path="${2:-}" esc_prefix="" out=""
    [[ -z "$db_path" || ! -f "$db_path" ]] && return 1
    [[ -n "$dir_path" ]] || return 1
    esc_prefix=$(_sql_escape "${dir_path}/")
    out=$(_sqro -list -noheader -nullvalue '' "$db_path" \
        "SELECT DISTINCT 'x' || hex(COALESCE(vm_name, '')) FROM vm_backups
         WHERE substr(backup_path, 1, length('$esc_prefix')) = '$esc_prefix'
         ORDER BY 1;" 2>/dev/null) || return 2
    [[ -z "$out" ]] || printf '%s\n' "$out"
    return 0
}

# Every VM name of the catalogue's backup records (145/T1): the distinct
# vm_name of the whole vm_backups table, whatever its rows' paths. The sweep
# maps each through vm_fs_name / vm_fs_name_legacy - never by comparing names
# with directory names as strings - to decide whether a directory whose name
# begins with '_' or '.' is a VM's backup directory, and to find the VM of a
# directory no row lies inside (a moved tree, a folder renamed without its
# rows).
# Args: $1 db_path
# Prints: one line per distinct name, 'x' followed by hex(vm_name) (sqlite
#   hex(), uppercase; 'x' alone for an empty or NULL name), so any byte of a
#   name is carried intact; sorted.
# Returns: 0 with the lines (nothing when the table has no row); 1 db_path
#   empty or not an existing file; 2 the query failed. Output is printed only
#   on success.
sqlite_get_all_backup_vm_names() {
    local db_path="${1:-}" out=""
    [[ -z "$db_path" || ! -f "$db_path" ]] && return 1
    out=$(_sqro -list -noheader -nullvalue '' "$db_path" \
        "SELECT DISTINCT 'x' || hex(COALESCE(vm_name, '')) FROM vm_backups
         ORDER BY 1;" 2>/dev/null) || return 2
    [[ -z "$out" ]] || printf '%s\n' "$out"
    return 0
}

# Per-VM chain summary for email report. Pipe-separated rows:
#   vm_name|total_chains|active|archived|broken|restore_points
# Excludes deleted+purged (vs sqlite_query_chain_health which excludes
# only deleted — kept distinct to preserve byte-identical email body).
# Args: (none — uses SQLITE_DB_PATH; SQLITE_MODULE_AVAILABLE check enforced)
sqlite_query_chain_health_email() {
    [[ "${SQLITE_MODULE_AVAILABLE:-0}" -ne 1 ]] && return 1
    [[ -z "${SQLITE_DB_PATH:-}" ]] && return 1
    _sqro -separator '|' "$SQLITE_DB_PATH" \
        "SELECT vm_name,
                COUNT(*) as total_chains,
                SUM(CASE WHEN chain_status='active' THEN 1 ELSE 0 END) as active,
                SUM(CASE WHEN chain_status='archived' THEN 1 ELSE 0 END) as archived,
                SUM(CASE WHEN chain_status='broken' THEN 1 ELSE 0 END) as broken,
                SUM(restorable_count) as restore_points
         FROM chain_health
         WHERE chain_status NOT IN ('deleted','purged')
         GROUP BY vm_name
         ORDER BY vm_name;" 2>/dev/null
}

# Export public function names
export -f sqlite_init_readonly
export -f sqlite_query_today_sessions
export -f sqlite_query_session_vm_backups_display
export -f sqlite_query_session_retention_summary
export -f sqlite_query_session_replication_summary
export -f sqlite_query_vm_history
export -f sqlite_query_last_success
export -f sqlite_query_recent_failures
export -f sqlite_query_today_replications
export -f sqlite_query_chain_health
export -f sqlite_query_storage_growth
export -f sqlite_query_storage_trends
export -f sqlite_query_storage_destination_summary
export -f sqlite_query_policy_summary
export -f sqlite_query_session_vm_backups
export -f sqlite_query_session_replication
export -f sqlite_query_session_summary
export -f sqlite_query_session_vm_counts
export -f sqlite_is_available
export -f sqlite_get_last_rotation_policy
export -f sqlite_get_last_run_rotation_policy
export -f sqlite_get_db_path
export -f sqlite_get_schema_version
export -f sqlite_get_marked_chains
export -f sqlite_is_session_active
export -f sqlite_get_restorable_chains
export -f sqlite_chain_health_summary
export -f sqlite_query_previous_config_value
export -f sqlite_query_previous_config_settings
export -f sqlite_get_protected_chain_count
export -f sqlite_get_last_successful_backup_at
export -f sqlite_get_tracked_periods
export -f sqlite_chain_period_exists_count
export -f sqlite_get_chain_created_count
export -f sqlite_get_vm_archive_lifecycle_events
export -f sqlite_get_vm_accumulate_flip
export -f sqlite_query_chain_health_email
export -f sqlite_get_open_backup_dir_records
export -f sqlite_get_backup_vm_names_in_dir
export -f sqlite_get_all_backup_vm_names
