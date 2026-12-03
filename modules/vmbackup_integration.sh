#!/bin/bash

#################################################################################
# VMBackup Integration Module - VM-First Directory Structure
#
# Provides the integration layer for VM-first backup paths:
#   /backup/vm_name/period/  (e.g., /mnt/backup/vms/my-vm/202602/)
#
# Core Functions:
#   - get_backup_dir()     - Returns full path to VM's current backup directory
#   - pre_backup_hook()    - Period boundary detection, chain archiving
#   - post_backup_hook()   - Manifest updates, retention cleanup
#
# Dependencies:
#   - rotation_module.sh      (policies, period IDs, paths)
#   - logging_module.sh       (CSV logging schema v3.0)
#   - retention_module.sh     (per-VM retention enforcement)
#   - config/default/         (configuration files)
#
#################################################################################

# Guard against multiple inclusion
[[ -n "${_VMBACKUP_INTEGRATION_LOADED:-}" ]] && return 0
readonly _VMBACKUP_INTEGRATION_LOADED=1

readonly VMBACKUP_INTEGRATION_VERSION="2.0"

#################################################################################
# CONFIGURATION
#################################################################################

INTEGRATION_SCRIPT_DIR="${INTEGRATION_SCRIPT_DIR:-$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")}"

#################################################################################
# MODULE LOADING
#################################################################################

load_vmbackup_modules() {
    local module module_path
    local modules=(rotation_module.sh logging_module.sh retention_module.sh)
    
    for module in "${modules[@]}"; do
        module_path="${INTEGRATION_SCRIPT_DIR}/${module}"
        if [[ -f "$module_path" ]]; then
            # shellcheck source=/dev/null
            source "$module_path" || {
                log_error "vmbackup_integration.sh" "load_vmbackup_modules" \
                    "Failed to source: $module (syntax error?)"
                return 1
            }
            log_debug "vmbackup_integration.sh" "load_vmbackup_modules" "Loaded: $module"
        else
            log_warn "vmbackup_integration.sh" "load_vmbackup_modules" "Module not found: $module_path"
        fi
    done
    
    # Load rotation config if available (use CONFIG_INSTANCE from vmbackup.sh)
    # FF-119: propagate the rc — a failed policy/exclusion config must fail CLOSED,
    # not silently revert never/accumulate/exclusion intent to the default policy.
    local instance="${CONFIG_INSTANCE:-default}"
    if declare -f load_rotation_config >/dev/null 2>&1; then
        load_rotation_config "$instance" || {
            log_error "vmbackup_integration.sh" "load_vmbackup_modules" \
                "load_rotation_config failed for instance '$instance' — refusing to continue with an incomplete rotation/exclusion policy (fail-closed)"
            return 1
        }
    fi

    # Report-only self-check of the rotation policy helpers: missing ones are
    # named, but never fail the load, whose rc decides whether vmbackup runs.
    local helper missing=""
    for helper in is_known_rotation_policy _rotation_policy_safe_default \
            _policy_warn_once _policy_warn_runid _policy_warn_store_path \
            _policy_warn_store_usable; do
        declare -f "$helper" >/dev/null 2>&1 || missing+=" $helper"
    done
    if [[ -n "$missing" ]]; then
        log_error "vmbackup_integration.sh" "load_vmbackup_modules" \
            "Rotation policy helpers missing:${missing} — rotation_module.sh did not load completely, so unrecognised rotation policies are not handled as designed"
    fi
    return 0
}

#################################################################################
# PATH FUNCTIONS
#################################################################################

# Get backup directory for a VM
# Args: $1 - vm_name
# Returns: Full path to VM's current backup directory (VM-first structure)
get_backup_dir() {
    local vm_name="$1"
    get_vm_backup_dir "$vm_name"
}

#################################################################################
# ACCUMULATE LIMIT CHECK (Pre-Backup)
#################################################################################

# Check accumulate chain depth and archive + force full if limit exceeded
# Args: $1 - vm_name
# Returns: 0 normally (sets recovery flag if limit hit); non-zero only if
#          vm_fs_name fails for an unsafe-named VM (NAME-02 fail-closed).
_check_accumulate_limit_pre_backup() {
    local vm_name="$1"
    local safe_name
    safe_name=$(vm_fs_name "$vm_name") || return $?
    local vm_dir="${BACKUP_PATH}${safe_name}"
    
    local hard_limit=${ACCUMULATE_HARD_LIMIT:-365}
    local warn_depth=${ACCUMULATE_WARN_DEPTH:-100}
    
    # Count LOGICAL restore points (a multi-disk VM backed up once = 1), not raw
    # .data files (one per disk per backup). FF-128: raw counting mis-scales
    # ACCUMULATE_WARN_DEPTH/HARD_LIMIT by disk count. Split declare/assign.
    local chain_depth
    chain_depth=$(get_restore_point_count "$vm_dir")
    
    # Warning threshold - log warning (fires independently of hard limit)
    if [[ "$chain_depth" -ge "$warn_depth" ]]; then
        log_warn "vmbackup_integration.sh" "_check_accumulate_limit_pre_backup" \
            "ACCUMULATE chain depth warning: $vm_name has $chain_depth backups (warn threshold: $warn_depth, limit: $hard_limit)"
    else
        log_debug "vmbackup_integration.sh" "_check_accumulate_limit_pre_backup" \
            "Accumulate chain depth OK: $vm_name has $chain_depth backups (warn: $warn_depth, limit: $hard_limit)"
    fi
    
    # Hard limit reached - archive chain and force full backup
    if [[ "$chain_depth" -ge "$hard_limit" ]]; then
        log_warn "vmbackup_integration.sh" "_check_accumulate_limit_pre_backup" \
            "ACCUMULATE chain depth limit reached: $vm_name ($chain_depth >= $hard_limit)"

        if declare -f is_dry_run >/dev/null 2>&1 && is_dry_run; then
            log_info "vmbackup_integration.sh" "_check_accumulate_limit_pre_backup" "[DRY-RUN] would archive accumulate chain + delete checkpoints/bitmaps + set recovery flag for VM: $vm_name"
            return 0
        fi
        
        # Archive the current chain using the comprehensive archive function
        if declare -f archive_existing_checkpoint_chain >/dev/null 2>&1; then
            log_info "vmbackup_integration.sh" "_check_accumulate_limit_pre_backup" \
                "Archiving accumulate chain for $vm_name before forced full backup"
            archive_existing_checkpoint_chain "$vm_name" "$vm_dir"
        fi
        
        # Delete QEMU checkpoint metadata so virtnbdbackup doesn't try to
        # clean up bitmaps that may no longer exist (causes "bitmap not found" errors)
        local checkpoints
        mapfile -t checkpoints < <(virsh checkpoint-list "$vm_name" --name 2>/dev/null | grep "^virtnbdbackup\.")
        if [[ ${#checkpoints[@]} -gt 0 ]]; then
            log_info "vmbackup_integration.sh" "_check_accumulate_limit_pre_backup" \
                "Deleting ${#checkpoints[@]} QEMU checkpoint(s) for $vm_name"
            for cp in "${checkpoints[@]}"; do
                if virsh checkpoint-delete "$vm_name" "$cp" --metadata 2>/dev/null; then
                    log_debug "vmbackup_integration.sh" "_check_accumulate_limit_pre_backup" \
                        "Deleted QEMU checkpoint: $cp"
                else
                    log_warn "vmbackup_integration.sh" "_check_accumulate_limit_pre_backup" \
                        "Failed to delete QEMU checkpoint: $cp (may not exist)"
                fi
            done
        fi
        
        # Remove stale dirty bitmaps from qcow2 disk images
        if declare -f remove_stale_qemu_bitmaps >/dev/null 2>&1; then
            remove_stale_qemu_bitmaps "$vm_name"
        fi
        
        # Set recovery flag to force full backup in backup_vm()
        mkdir -p "${TEMP_DIR}" 2>/dev/null
        touch "${TEMP_DIR}/vmbackup-recovery-${vm_name}.flag"
        log_info "vmbackup_integration.sh" "_check_accumulate_limit_pre_backup" \
            "Recovery flag set - next backup will be FULL for $vm_name"
        
        return 0
    fi
    
    return 0
}

#################################################################################
# BACKUP LIFECYCLE HOOKS
#################################################################################

# Pre-backup hook - called before starting VM backup
# Handles period boundary detection and chain archiving
# Args: $1 - vm_name
# Returns: 0 to continue, 1 to skip backup
pre_backup_hook() {
    local vm_name="$1"
    local policy=$(get_vm_rotation_policy "$vm_name")
    
    log_debug "vmbackup_integration.sh" "pre_backup_hook" \
        "Entry: vm='$vm_name' policy='$policy'"
    
    # Check for exclusion. NAME-02 (118-spaces): return the DEDICATED exclusion rc
    # so backup_vm can tell an intentional policy=never skip apart from a
    # pre-backup ERROR (e.g. the vm_fs_name hash failure below, which returns its
    # own non-zero) — the latter must be reported FAILED, not silently EXCLUDED.
    [[ "$policy" == "never" ]] && {
        log_info "vmbackup_integration.sh" "pre_backup_hook" \
            "VM $vm_name excluded by rotation policy (never)"
        return "${BACKUP_RC_EXCLUDED:-2}"
    }
    
    # Create state backup at start of session
    declare -f backup_state_files >/dev/null 2>&1 && backup_state_files
    
    # Daily log rotation (OPS-01): runs at most once per calendar day, independent
    # of state-backup gating. Gated by ${STATE_DIR}/.last_rotation sentinel.
    if declare -f cleanup_old_logs >/dev/null 2>&1; then
        local rotation_sentinel="${STATE_DIR}/.last_rotation"
        local today_stamp
        today_stamp=$(date +%Y-%m-%d)
        if [[ ! -f "$rotation_sentinel" ]] || [[ "$(cat "$rotation_sentinel" 2>/dev/null)" != "$today_stamp" ]]; then
            cleanup_old_logs && echo "$today_stamp" > "$rotation_sentinel"
        fi
    fi
    
    # Handle accumulate policy - check chain depth limit
    if [[ "$policy" == "accumulate" ]]; then
        log_debug "vmbackup_integration.sh" "pre_backup_hook" \
            "Accumulate policy for '$vm_name' - checking chain depth limit"
        # FF-129: propagate the rc — _check_accumulate_limit_pre_backup fails
        # CLOSED (vm_fs_name || return $?) on an unsafe-named VM when sha256sum is
        # unavailable (NAME-02); the non-accumulate path below already propagates
        # the same failure. Do not launder it into rc 0 / an empty backup_dir.
        _check_accumulate_limit_pre_backup "$vm_name" || return $?
        return 0
    fi
    
    local current_period=$(get_period_id "$policy")
    local safe_name
    safe_name=$(vm_fs_name "$vm_name") || return $?
    local vm_dir="${BACKUP_PATH}${safe_name}"
    
    # Use list_vm_periods (sorted newest-first) to find last period
    local last_period=""
    if declare -f list_vm_periods >/dev/null 2>&1; then
        last_period=$(list_vm_periods "$vm_name" | head -1)
    fi
    
    if [[ -n "$last_period" && "$last_period" != "$current_period" ]]; then
        log_info "vmbackup_integration.sh" "pre_backup_hook" \
            "Period boundary detected: $last_period -> $current_period (vm: $vm_name)"
        
        # Archive active chains from previous period. FF-187: capture the rc —
        # archive_active_chains returns 1 when the shared mover fails, leaving the
        # closing period's chain OUTSIDE the canonical .archives/ layout.
        local _archive_rc=0
        if declare -f archive_active_chains >/dev/null 2>&1; then
            archive_active_chains "$vm_name" "$last_period" "period_boundary"
            _archive_rc=$?
        fi
        
        # Log period lifecycle. FF-187: only record a CLEAN period_closed when the
        # boundary archive actually succeeded — a failed archive must be logged as
        # an error, not misrepresented as a clean close. period_created still fires
        # so the new period is tracked.
        if declare -f log_period_lifecycle >/dev/null 2>&1; then
            if (( _archive_rc == 0 )); then
                log_period_lifecycle "period_closed" "$vm_name" "$last_period" "$policy" \
                    "${vm_dir}/${last_period}" "" "" "0" "0" "0" "" "" ""
            else
                log_error "vmbackup_integration.sh" "pre_backup_hook" \
                    "Boundary archive FAILED for $vm_name period $last_period (rc=$_archive_rc) — chain left outside .archives/; NOT recording a clean period_closed"
            fi
            log_period_lifecycle "period_created" "$vm_name" "$current_period" "$policy" \
                "${vm_dir}/${current_period}" "" "" "0" "0" "0" "$last_period" "" ""
        fi
        
        # Validate time progression (clock skew detection)
        if declare -f validate_time_progression >/dev/null 2>&1; then
            validate_time_progression "$vm_name" "$current_period" "$last_period" || \
                log_warn "vmbackup_integration.sh" "pre_backup_hook" \
                    "Clock skew detected for $vm_name - proceeding with caution"
        fi
    fi
    
    return 0
}

# Post-backup hook - called after VM backup completes
# Handles manifest updates, retention, and logging
# Args: $1 - vm_name
#       $2 - backup_status (success|failed|skipped)
#       $3 - backup_type (full|incremental|copy)
#       $4 - backup_size_bytes
#       $5 - backup_duration_seconds
#       $6 - error_message (optional)
post_backup_hook() {
    local vm_name="$1"
    local backup_status="$2"
    local backup_type="$3"
    local backup_size_bytes="${4:-0}"
    local backup_duration_seconds="${5:-0}"
    local error_message="${6:-}"
    
    log_debug "vmbackup_integration.sh" "post_backup_hook" \
        "Entry: vm='$vm_name' status=$backup_status type=$backup_type size=$backup_size_bytes duration=${backup_duration_seconds}s"
    
    local policy
    policy=$(get_vm_rotation_policy "$vm_name")
    local period_id
    period_id=$(get_period_id "$policy")
    local backup_dir
    backup_dir=$(get_vm_backup_dir "$vm_name")
    
    if [[ "$backup_status" == "success" ]]; then
        # Generate restore point ID (DUP-10: disk-derived, not manifest-derived)
        local chain_id
        chain_id=$(get_active_chain_id_from_disk "$vm_name")
        if [[ -z "$chain_id" ]]; then
            # First backup in this chain — derive from "now" using same shape
            chain_id="chain-$(date +%Y-%m-%d)"
            log_debug "vmbackup_integration.sh" "post_backup_hook" \
                "Initial chain_id='$chain_id' for '$vm_name' (no prior chain on disk)"
        fi

        # Unified count: same value used for restore_point_id and chain_health.
        # Closes the L283 divergence the workaround comment documented.
        local checkpoint
        checkpoint=$(get_restore_point_count "$backup_dir")

        local restore_point_id
        restore_point_id=$(generate_restore_point_id "$vm_name" "$period_id" "$chain_id" "$checkpoint")
        # DUP-10: add_restore_point call removed (writer to dead file).
        
        # Log chain lifecycle exactly once per logical chain (FF-130). The old
        # `-eq 0` gate was dead: get_restore_point_count is read AFTER the backup,
        # so $checkpoint is always >=1 on success; and for copy-mode it is a
        # presence count (always 1), so no post-backup disk value marks a chain's
        # birth. Dedup on chain_id — the canonical logical-chain identity — by
        # asking the catalogue whether a chain_created was already recorded for it.
        # Fail-closed against duplicates: fire only on a CONFIRMED zero prior count;
        # an unknown/unavailable catalogue means no fire (matches the pre-fix state).
        if declare -f log_chain_lifecycle >/dev/null 2>&1; then
            local prior_chain_created=1
            if declare -f sqlite_get_chain_created_count >/dev/null 2>&1; then
                prior_chain_created=$(sqlite_get_chain_created_count \
                    "${SQLITE_DB_PATH:-}" "$vm_name" "$chain_id" 2>/dev/null) || prior_chain_created=1
            fi
            if [[ "${prior_chain_created:-1}" == "0" ]]; then
                log_chain_lifecycle "chain_created" "$vm_name" "$chain_id" "$period_id" \
                    "$backup_dir" "." "1" "$backup_size_bytes" "" "" "$backup_type" \
                    "$(date -u '+%Y-%m-%d %H:%M:%S')" ""
            fi
        fi
        
        # G2/G7: Update chain health in SQLite (success)
        # DUP-10: $checkpoint is already the disk-based count (see chain_id derivation above).
        # 147/C1: the ninth argument is the domain's UUID: the one value
        # perform_backup read from libvirt just before the engine's last attempt
        # (_ENGINE_INVOKED_UUID), so this row and the backup's vm_backups row
        # agree. It is read now only when no engine run is recorded for this VM.
        # Empty -> NULL, "unknown".
        if declare -f sqlite_update_chain_health >/dev/null 2>&1; then
            local vm_uuid=""
            if [[ -n "${_ENGINE_INVOKED_VM:-}" && "${_ENGINE_INVOKED_VM:-}" == "$vm_name" ]]; then
                vm_uuid="${_ENGINE_INVOKED_UUID:-}"
            else
                vm_uuid=$(lv_domain_uuid "$vm_name" 2>/dev/null) || vm_uuid=""
            fi
            sqlite_update_chain_health "$vm_name" "$period_id" "$backup_dir" \
                "active" "$checkpoint" "" "" "$policy" "$vm_uuid"
        fi
        
    elif [[ "$backup_status" == "failed" ]]; then
        # G1: Handle failure - log to chain health with error (DUP-10: disk-derived)
        local chain_id
        chain_id=$(get_active_chain_id_from_disk "$vm_name")

        if [[ -n "$chain_id" ]] && declare -f sqlite_update_chain_health >/dev/null 2>&1; then
            local checkpoint
            checkpoint=$(get_restore_point_count "$backup_dir")
            # 147/C1: only a backup that reached the engine (perform_backup set
            # _ENGINE_INVOKED_VM for it) passes a ninth argument, the domain
            # UUID read just before the engine's last attempt: the chain on
            # disk is then the one the engine was writing for this domain. No
            # libvirt read here. A backup that failed before the engine (a
            # stale-metadata directory refused, or whose archive failed) did
            # not write the chain in its folder, which may be another machine's,
            # so it passes none (sqlite_update_chain_health's header says what
            # vm_uuid then becomes).
            local -a uuid_arg=()
            if [[ -n "${_ENGINE_INVOKED_VM:-}" && "${_ENGINE_INVOKED_VM:-}" == "$vm_name" ]]; then
                uuid_arg=("${_ENGINE_INVOKED_UUID:-}")
            fi
            sqlite_update_chain_health "$vm_name" "$period_id" "$backup_dir" \
                "active" "$checkpoint" "backup_failed" "$error_message" "$policy" "${uuid_arg[@]}"
        fi
        
        log_warn "vmbackup_integration.sh" "post_backup_hook" \
            "Backup failed for $vm_name: $error_message"
    fi
    
    # Run retention cleanup (skip on failure to avoid cascading issues)
    if [[ "$backup_status" == "success" ]] && declare -f run_retention_for_vm >/dev/null 2>&1; then
        # Tier 0 (Bug 1 fix): Stub cleanup MUST run before retention so just-mkdir'd
        # or pre-existing empty period dirs do not inflate get_vm_periods()'s count.
        if declare -f _remove_empty_period_dirs >/dev/null 2>&1; then
            _remove_empty_period_dirs "$vm_name" "post_backup"
        fi

        # Tier 1: Active policy retention (count-based, current policy format)
        run_retention_for_vm "$vm_name"
        
        # Tier 2: Orphaned policy retention (age-based): period directories of
        # previous policy formats, and the flat chain and VM-root .archives a
        # change away from accumulate stranded (_stranded_accum_pass). The latter
        # is mirrored read-only, in a dry run, by backup_vm's dry-run success
        # branch (vmbackup.sh, stranded_accumulate_preview); change the two
        # together. The mirror judges with no running session and without the
        # records a real run writes before its retention, so on the night of a
        # VM's first successful backup after a move back from never it can
        # keep the chain without the WARN this pass logs (see the DRY RUN part
        # of the STRANDED ACCUMULATE CHAIN banner, retention_module.sh).
        if declare -f run_orphan_retention_for_vm >/dev/null 2>&1; then
            run_orphan_retention_for_vm "$vm_name"
        fi
    fi
    
    return 0
}

#################################################################################
# UTILITY FUNCTIONS
#################################################################################

# Get the current period id for a VM (replaces legacy get_current_month).
# backup_vm compares a backup folder's full-backup marker with it, and
# backup_vm_config names a period's kept first config copy with it.
# A VM that has a per-VM override gets the period of its own effective policy,
# so that its chain restarts at that policy's boundary and not at each boundary
# of the host default. That holds only while the host default policy has a
# period id: an empty host period (a host default of never, or one that is not
# a known policy) leaves every VM on the host default's value, so that such a
# host keeps the behaviour it had before this function took a VM name
# (backup_vm compares every marker with an empty id there).
# The test for "this VM has an override" repeats the one in
# get_vm_rotation_policy (rotation_module.sh); change the two together.
# Args: $1 - VM name (optional; without it the host default's period id)
# Returns: the period id on stdout, with status
#          10 - the id is the period of the VM's own effective policy
#               (get_period_id of get_vm_rotation_policy)
#          otherwise - the id is the host default policy's (empty for never
#               or an unknown policy), with get_period_id's status for it.
#               A VM whose own policy has no period id (never) gets this too.
get_current_month() {
    local vm_name="${1:-}"
    local host_period host_rc
    host_period=$(get_period_id "${DEFAULT_ROTATION_POLICY:-monthly}")
    host_rc=$?
    if [[ -n "$vm_name" && -n "$host_period" ]] \
        && [[ -v "VM_POLICY[$vm_name]" && -n "${VM_POLICY[$vm_name]}" ]]; then
        local own_period
        own_period=$(get_period_id "$(get_vm_rotation_policy "$vm_name")")
        if [[ -n "$own_period" ]]; then
            # Status 10 tells the caller this is the VM's own period, not the
            # host default's; backup_vm's override block acts on it.
            echo "$own_period"
            return 10
        fi
    fi
    echo "$host_period"
    return "$host_rc"
}

# NOTE: get_chain_size(), get_total_dir_size(), get_restore_point_count()
# are defined in vmbackup.sh with fuller implementations that count .data files.
# These wrappers were removed to avoid duplication - vmbackup.sh definitions take precedence.

#################################################################################
# INITIALIZATION
#################################################################################

# Initialize integration on source
_init_vmbackup_integration() {
    # Ensure base logging exists before loading modules
    declare -f log_debug >/dev/null 2>&1 || log_debug() { :; }
    declare -f log_info >/dev/null 2>&1 || log_info() { echo "[INFO] $3"; }
    declare -f log_warn >/dev/null 2>&1 || log_warn() { echo "[WARN] $3" >&2; }
    declare -f log_error >/dev/null 2>&1 || log_error() { echo "[ERROR] $3" >&2; }
    
    # Load modules. FF-131: propagate the rc — a submodule that fails to source
    # (partial/corrupt install) or a failed rotation-config load (FF-119) must
    # reach vmbackup.sh's die path (source "$integration_module" ... else die,
    # vmbackup.sh:7136-7139), not be swallowed and run without rotation/logging/
    # retention functions (backup_dir='' -> silent mis-writes under nounset-off).
    load_vmbackup_modules || return 1
    
    log_info "vmbackup_integration.sh" "init" \
        "Integration module v${VMBACKUP_INTEGRATION_VERSION} loaded (VM-first)"
}

# Run initialization
_init_vmbackup_integration
