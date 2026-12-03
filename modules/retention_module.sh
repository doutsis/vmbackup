#!/bin/bash

#################################################################################
# Retention Module - Period and Chain Cleanup for VM-First Backup Structure
#
# Handles retention policy enforcement, identifying old periods/chains for
# removal and archiving chains before period rotation.
#
# RETENTION POLICIES:
#   daily    - Keep RETENTION_DAYS periods
#   weekly   - Keep RETENTION_WEEKS periods
#   monthly  - Keep RETENTION_MONTHS periods
#   accumulate - Warn at ACCUMULATE_WARN_DEPTH, archive + force full at ACCUMULATE_HARD_LIMIT;
#                archived chains capped by ACCUMULATE_RETAIN_POINTS (unset = unlimited)
#
# Dependencies:
#   - rotation_module.sh: get_vm_rotation_policy(), get_retention_limit(),
#     vm_configured_policy_is_known(), _v3_refusal_phrase()
#   - logging_module.sh: log_retention_action()
#   - lib/sqlite_ro.sh: typed catalogue readers, including the accumulate
#     archive pass's sqlite_get_vm_archive_lifecycle_events()
#   - lib/sqlite_module.sh: sqlite_log_config_event() (the stranded-directory
#     sweep's absence records)
#   - lib/vm_name_utils.sh: vm_fs_name(), vm_fs_name_legacy()
#   - lib/libvirt.sh: lv_list_all_domains() (the stranded-directory sweep and
#     reclaim)
#   - lib/vm_lock.sh: create_lock(), remove_lock(), vm_lock_file(),
#     vm_lock_holder_live() (the stranded-directory reclaim)
#
# Usage:
#   source retention_module.sh
#   run_retention_for_vm "vm-name"
#   archive_active_chains "vm-name" "202601"
#################################################################################

# Guard against multiple inclusion
[[ -n "${_RETENTION_MODULE_LOADED:-}" ]] && return 0
readonly _RETENTION_MODULE_LOADED=1

# Module version
readonly RETENTION_MODULE_VERSION="2.1"

#################################################################################
# CONFIGURATION DEFAULTS
#################################################################################

# Orphan retention defaults (can be overridden in config)
: "${RETENTION_ORPHAN_ENABLED:=true}"
: "${RETENTION_ORPHAN_MAX_AGE_DAYS:=90}"
: "${RETENTION_ORPHAN_MIN_AGE_DAYS:=7}"
: "${RETENTION_ORPHAN_DRY_RUN:=false}"

#################################################################################
# PROTECTION CHECKS
#################################################################################

# Check if any chain in a period is protected (purge_eligible=0)
# Args: $1 - vm_name
#       $2 - period_id
# Returns: 0 if protected (should NOT delete), 1 if deletable
_is_period_protected() {
    local vm_name="$1"
    local period_id="$2"
    local db_path="${VMBACKUP_DB:-${BACKUP_PATH%/}/_state/vmbackup.db}"

    # If DB unavailable, allow deletion (backward compatible)
    [[ ! -f "$db_path" ]] && return 1

    # Phase 4 commit 4a: typed read via lib/sqlite_ro.sh.
    local protected_count
    protected_count=$(sqlite_get_protected_chain_count "$db_path" "$vm_name" "$period_id")

    if [[ "${protected_count:-0}" -gt 0 ]]; then
        log_info "retention_module.sh" "_is_period_protected" \
            "Period $vm_name/$period_id is protected ($protected_count chain(s) with purge_eligible=0)"
        return 0
    fi
    return 1
}

#################################################################################
# PERIOD DISCOVERY
#################################################################################
#
# UNI-007 (Phase 3): get_vm_periods, get_all_vm_periods, detect_period_policy,
# and calculate_any_period_age were lifted from this module to lib/period.sh
# in commit 1 of Phase 3 (hard cutover, no shim wrappers — D3). All callers
# in this file were migrated to the new (vm_dir, ...)/( vm_dir, policy)
# signatures. The lib is sourced at startup from both vmbackup.sh and (in
# commit 2) vmrestore.sh.
#
# - get_vm_periods(vm_dir)              — cross-format FS enumeration
# - get_vm_periods_for_policy(vm_dir,p) — policy-driven filter
# - detect_period_policy(period_id)     — pure string parse
# - calculate_any_period_age(period_id) — UTC age in days; lifted from
#                                          rotation_module.sh::calculate_period_age
#                                          (the production path) verbatim. The
#                                          old shim-with-fallback in this file
#                                          was removed; equivalence proven by
#                                          tests/109-phase3-period-vectors.sh.
#

# Count periods for a VM
# Args: $1 - vm_name
# Returns: period count
# UNI-007 (Phase 3): now consumes lib/period.sh::get_vm_periods_for_policy.
# Caller still passes vm_name; we resolve vm_dir + policy here. count_vm_periods
# retains its (vm_name) signature but gains a get_vm_rotation_policy dependency
# (vmbackup-only, defined in modules/rotation_module.sh — same load order, safe).
count_vm_periods() {
    local vm_name="$1"
    local safe_name vm_dir policy
    safe_name=$(vm_fs_name "$vm_name") || return $?
    vm_dir="${BACKUP_PATH}${safe_name}"
    policy=$(get_vm_rotation_policy "$vm_name")
    get_vm_periods_for_policy "$vm_dir" "$policy" | grep -c . || true
}

# Get orphaned periods - directories from a different policy than current
# Args: $1 - vm_name
# Returns: Newline-separated list of orphaned period IDs
# UNI-007 (Phase 3): consumes lib/period.sh helpers. Resolves vm_dir + policy
# locally and passes them in (per Phase 3 spec §2.2 caller responsibilities).
get_orphaned_periods() {
    local vm_name="$1"
    local safe_name vm_dir policy
    safe_name=$(vm_fs_name "$vm_name") || return $?
    vm_dir="${BACKUP_PATH}${safe_name}"
    policy=$(get_vm_rotation_policy "$vm_name")
    local all_periods=$(get_vm_periods "$vm_dir")
    local current_periods=$(get_vm_periods_for_policy "$vm_dir" "$policy")
    
    [[ -z "$all_periods" ]] && return 0
    
    # Return periods in all but not in current (orphans)
    # Use comm to find entries only in all_periods
    comm -23 <(echo "$all_periods" | sort) <(echo "$current_periods" | sort) 2>/dev/null
}

# Calculate orphan age based on last SUCCESSFUL backup (from database)
# This is the correct age calculation for orphan retention decisions.
# Args: $1 - vm_name
#       $2 - period_id
# Returns: age in days since last successful backup; the period's age, from the
#          date in its name, if none is recorded or the DB or its record cannot be read
calculate_orphan_age() {
    local vm_name="$1"
    local period_id="$2"
    local db_path="${VMBACKUP_DB:-${BACKUP_PATH%/}/_state/vmbackup.db}"
    
    # Check DB exists
    [[ ! -f "$db_path" ]] && {
        log_warn "retention_module.sh" "calculate_orphan_age" \
            "Database not found: $db_path - falling back to period age"
        calculate_any_period_age "$period_id"
        return $?
    }
    
    # Query for last successful backup to this period
    # NOTE: Period IDs use LOCAL date; DB timestamps (created_at) use UTC.
    # Match on backup_path (contains actual directory name), not on created_at.
    # See DATETIME_BUGS.md H2.
    # Phase 4 commit 4a: typed read via lib/sqlite_ro.sh.
    # FF-116 fail-closed: capture the helper's rc. It returns non-zero (rc 2,
    # empty stdout) on a sqlite3 QUERY FAILURE — indistinguishable from the
    # legitimate rc-0 empty result for a genuinely-unbacked period. On failure,
    # fall back to period age with a WARN, exactly as the DB-absent branch
    # above; the no-record branch below takes the same age, logged at DEBUG.
    local last_success
    if ! last_success=$(sqlite_get_last_successful_backup_at "$db_path" "$vm_name" "$period_id"); then
        log_warn "retention_module.sh" "calculate_orphan_age" \
            "Query failed for $vm_name/$period_id - falling back to period age (fail-closed)"
        calculate_any_period_age "$period_id"
        return $?
    fi
    
    # No successful backup found - age the period from the date in its name
    if [[ -z "$last_success" || "$last_success" == "" ]]; then
        log_debug "retention_module.sh" "calculate_orphan_age" \
            "No successful backup found for $vm_name/$period_id - falling back to period age"
        calculate_any_period_age "$period_id"
        return $?
    fi
    
    # Calculate days since last successful backup
    # NOTE: DB timestamps (created_at) are UTC bare. Must append " UTC" so
    # date -d does not misinterpret as local time (C1 fix — DATETIME_BUGS.md).
    # _stranded_utc_epoch and the age step of _stranded_accum_pass read a
    # catalogue time and count whole days the same way as here and below;
    # change them together.
    local last_epoch now_epoch
    last_epoch=$(date -d "${last_success} UTC" +%s 2>/dev/null)
    if [[ -z "$last_epoch" ]]; then
        log_warn "retention_module.sh" "calculate_orphan_age" \
            "Could not parse date '$last_success' - falling back to period age"
        calculate_any_period_age "$period_id"
        return $?
    fi
    
    now_epoch=$(date +%s)
    local age_days=$(( (now_epoch - last_epoch) / 86400 ))
    
    log_debug "retention_module.sh" "calculate_orphan_age" \
        "$vm_name/$period_id: last successful backup=$last_success, age=${age_days}d"
    
    echo "$age_days"
}

#################################################################################
# RETENTION POLICY ENFORCEMENT
#################################################################################

# Run retention cleanup for a single VM
# Args: $1 - vm_name
#       $2 - dry_run (optional, true for simulation)
# Returns: 0 on success, 1 on error
run_retention_for_vm() {
    local vm_name="$1"
    local dry_run="${2:-false}"
    local trigger="${3:-post_backup}"
    local safe_name
    safe_name=$(vm_fs_name "$vm_name") || return $?
    local vm_dir="${BACKUP_PATH}${safe_name}"
    local policy=$(get_vm_rotation_policy "$vm_name")
    
    # Judge the CONFIGURED policy: an unrecognised one reaches this function as
    # the safe default above, whose early return below would skip the refusal.
    local _v3_raw _v3_rc
    _v3_raw=$(vm_configured_policy_is_known "$vm_name"; _v3_prc=$?; printf x; exit "$_v3_prc")
    _v3_rc=$?
    _v3_raw="${_v3_raw%x}"
    if [[ $_v3_rc -ne 0 ]]; then
        log_error "retention_module.sh" "run_retention_for_vm" \
            "Refusing retention for VM '$vm_name': $(_v3_refusal_phrase "$_v3_rc" "$_v3_raw")"
        log_retention_action "error" "$vm_name" "vm_retention" \
            "$vm_dir" "" "$_v3_raw" "0" "0" \
            "" "0" "unknown_policy" "$trigger" "false" "retention_module"
        return 1
    fi

    # Skip excluded VMs
    [[ "$policy" == "never" ]] && return 0
    
    # Accumulate policy - limit check handled pre-backup (vmbackup_integration.sh)
    # After a successful backup, or for a VM the run skips: log the depth, then
    # cap archived history (ACCUMULATE_RETAIN_POINTS)
    # LIVE-CHAIN TEST: the *.data find below is repeated as the keep-last probe
    # in _remove_orphan_period and in _stranded_live_chain_test (the candidate
    # test of the stranded-accumulate pass, which also lists a stranded flat
    # chain's *.data files with it); change all three together.
    [[ "$policy" == "accumulate" ]] && {
        local backup_count=$(find "$vm_dir" -maxdepth 1 -type f -name "*.data" 2>/dev/null | wc -l)
        local hard_limit=${ACCUMULATE_HARD_LIMIT:-365}
        log_debug "retention_module.sh" "run_retention_for_vm" \
            "Accumulate policy: $vm_name chain depth=$backup_count (limit=$hard_limit)"
        _accumulate_retain_points_pass "$vm_name" "$dry_run" "$trigger"; return 0
    }
    
    local retention_limit=$(get_retention_limit "$policy")
    # FF-5: retention_limit drives the deletion arithmetic below. A blank,
    # whitespace, negative, or non-numeric value (e.g. an operator writing
    # RETENTION_WEEKS= as an "unlimited" guess) resolves to 0 in the -le test
    # and in $((period_count - retention_limit)), making to_remove ==
    # period_count so `head -n` selects EVERY period and all but the
    # keep-last-guarded newest are deleted silently, rc 0, every run. Fail
    # closed: reject non-numeric limits and skip retention for this VM. "0"
    # and positive integers are valid and behave exactly as before.
    if [[ ! "$retention_limit" =~ ^[0-9]+$ ]]; then
        log_error "retention_module.sh" "run_retention_for_vm" \
            "Invalid retention limit '$retention_limit' for policy '$policy' (check RETENTION_DAYS/RETENTION_WEEKS/RETENTION_MONTHS in vmbackup.conf) - SKIPPING retention for $vm_name (fail-closed, no periods removed)"
        log_retention_action "error" "$vm_name" "vm_retention" \
            "$vm_dir" "" "$policy" "0" "0" \
            "" "0" "invalid_limit" "$trigger" "false" "retention_module"
        return 1
    fi
    # UNI-007 (Phase 3): consumes lib/period.sh::get_vm_periods_for_policy.
    # vm_dir + policy already resolved at function top.
    # Sort chronologically (period IDs sort lexically == chronologically for
    # daily YYYYMMDD, weekly YYYY-Www, monthly YYYYMM) so the subsequent
    # `head -n "$to_remove"` selects the OLDEST periods. The lib function
    # honours an "UNSORTED — caller sorts" contract (R2); without this
    # sort, `find` returns entries in ext4 htree hash order and `head`
    # picks a non-deterministic period — including, in production, the
    # current week — which deletes the active chain and forces a FULL
    # backup every night until count drops back within retention_limit.
    local periods=$(get_vm_periods_for_policy "$vm_dir" "$policy" | sort)
    local period_count
    period_count=$(echo "$periods" | grep -c . || true)
    
    log_debug "retention_module.sh" "run_retention_for_vm" \
        "$vm_name: policy=$policy count=$period_count limit=$retention_limit"
    
    # Within limits - nothing to do
    if [[ "$period_count" -le "$retention_limit" ]]; then
        log_retention_action "evaluate" "$vm_name" "vm_retention" \
            "$vm_dir" "" "$policy" "$retention_limit" "$period_count" \
            "" "0" "within_limit" "$trigger" "true" "retention_module"
        return 0
    fi
    
    # Calculate and remove excess periods
    local to_remove=$((period_count - retention_limit))
    log_info "retention_module.sh" "run_retention_for_vm" \
        "Retention cleanup: $vm_name - removing $to_remove old period(s)"
    
    local old_periods=$(echo "$periods" | head -n "$to_remove")
    local failed=0 period_id
    
    for period_id in $old_periods; do
        _remove_period "$vm_name" "$period_id" "$dry_run" "false" "retention" "$trigger" || ((failed++))
    done
    
    [[ "$failed" -gt 0 ]] && {
        log_error "retention_module.sh" "run_retention_for_vm" \
            "Failed to remove $failed period(s) for $vm_name"
        return 1
    }
    return 0
}

#################################################################################
# ORPHANED POLICY RETENTION (Tier 2)
#
# Age-based cleanup for period directories from previous rotation policies.
# When a VM's policy changes (e.g., weekly → monthly), old format directories
# become orphaned. This function handles their cleanup based on age.
# It also reclaims a stranded accumulate chain: the flat chain and VM-root
# .archives that a change away from accumulate leaves, aged from that change
# (_stranded_accum_pass; see the STRANDED ACCUMULATE CHAIN section).
# The stranded-directory reclaim (145/R1, trigger orphan_dir; see RECLAIMING A
# DUE STRANDED BACKUP DIRECTORY) goes through this tier too: there no age is
# read - the grace period has already decided - and every period folder of
# the directory goes.
#################################################################################

# Run orphan retention cleanup for a single VM: its stranded accumulate chain
# (_stranded_accum_pass), then its orphaned period directories
# Args: $1 - vm_name
#       $2 - dry_run (optional, overrides RETENTION_ORPHAN_DRY_RUN for the period
#            directories; the stranded-accumulate pass is a dry run whenever
#            RETENTION_ORPHAN_DRY_RUN is 'true', whatever this says)
#       $3 - trigger (optional, default orphan_retention)
#       $4 - (trigger orphan_dir only, 145/R1) the stranded backup directory of
#            a VM no longer in libvirt whose grace period has run out
#            (run_stranded_dir_reclaim). For that trigger the grace period
#            alone has decided: EVERY period folder in THIS directory goes,
#            whatever its format or age - no age window and no MIN/MAX check -
#            subject to protection (read fail-closed), the safety check and the
#            unrecognised-policy refusal; keep-last does not apply; and the
#            stranded-accumulate pass does not run (this function touches
#            nothing but period folders there; what vmbackup wrote at the
#            directory's top level is the reclaim's own step,
#            _sd_reclaim_own). Folders are removed from $4 as given, never
#            from a path rebuilt from the VM name.
# Returns: non-zero for the unrecognised-policy refusal, the MIN/MAX config
#          error (never for trigger orphan_dir), a trigger orphan_dir $4 that
#          is not a backup directory directly under BACKUP_PATH, a VM folder
#          name that cannot be derived, a period directory whose removal fails
#          or is refused by the safety check, and a failed removal in the
#          stranded-accumulate pass; 0 otherwise, including every refusal the
#          stranded-accumulate pass makes (flip_unestablished, protected,
#          no_newer_backup, safety_check_failed, newer_than_flip,
#          recordability), the period sweep's protected and last-period skips,
#          and, for trigger orphan_dir, a folder kept because its protection
#          flag cannot be read or because it is a symbolic link
# Logs: the period sweep closes with one INFO line, '<vm> orphan retention:
#       deleted=N aging=N protected=N failed=N kept=N would_remove=N', when any
#       count but failed is above zero: deleted = folders removed; aging and
#       protected = orphans held for their age (between MIN and MAX, under
#       MIN); failed = a removal refused or failed; kept = folders a guard of
#       _remove_orphan_period kept (keep-last, protection, and for trigger
#       orphan_dir an unreadable protection flag or a symbolic link);
#       would_remove = folders a preview named. A preview's deleted is 0.
run_orphan_retention_for_vm() {
    local vm_name="$1"
    local dry_run="${2:-${RETENTION_ORPHAN_DRY_RUN:-false}}"
    local trigger="${3:-orphan_retention}"
    local od_dir="" _od_stub=false _od_s=""
    if [[ "$trigger" == "orphan_dir" ]]; then
        od_dir="${4:-}"
        if ! _orphan_dir_is_valid "$od_dir"; then
            log_error "retention_module.sh" "run_orphan_retention_for_vm" \
                "Refusing orphan retention for VM '$vm_name' (trigger=orphan_dir): '$od_dir' is not a backup directory directly under BACKUP_PATH"
            _SD_DONE_REFUSED=true
            _sd_done_why "'$od_dir' is not a backup directory directly under BACKUP_PATH"
            return 1
        fi
    fi
    
    # Check if orphan retention is enabled. stranded_accumulate_preview repeats
    # this test; change the two together.
    [[ "${RETENTION_ORPHAN_ENABLED:-true}" != "true" ]] && {
        log_debug "retention_module.sh" "run_orphan_retention_for_vm" \
            "Orphan retention disabled - skipping $vm_name"
        return 0
    }

    # Judge the CONFIGURED policy: an unrecognised one reaches
    # get_orphaned_periods as the safe default, whose period set is empty, so
    # every period directory would be classed an orphan and deleted once past
    # the max age.
    local _v3_raw _v3_rc
    _v3_raw=$(vm_configured_policy_is_known "$vm_name"; _v3_prc=$?; printf x; exit "$_v3_prc")
    _v3_rc=$?
    _v3_raw="${_v3_raw%x}"
    if [[ $_v3_rc -ne 0 ]]; then
        log_error "retention_module.sh" "run_orphan_retention_for_vm" \
            "Refusing orphan retention for VM '$vm_name': $(_v3_refusal_phrase "$_v3_rc" "$_v3_raw")"
        local _v3_safe
        _v3_safe=$(vm_fs_name "$vm_name") || _v3_safe=""
        log_retention_action "error" "$vm_name" "orphan_retention" \
            "${_v3_safe:+${BACKUP_PATH}${_v3_safe}}" "" "$_v3_raw" "" "0" \
            "" "0" "unknown_policy" "$trigger" "false" "retention_module"
        return 1
    fi
    
    local policy=$(get_vm_rotation_policy "$vm_name")
    
    # Orphan retention runs for EVERY policy, including never/accumulate. Those two
    # mint no periodic directory of their own (accumulate keeps a flat chain at the
    # VM root, never keeps nothing), and get_vm_periods_for_policy returns empty for
    # them, so get_orphaned_periods yields exactly the period dirs stranded by a
    # PRIOR policy -- the leak this feature exists to reclaim. Do NOT reinstate a
    # "return 0 for never/accumulate" skip: it made those the only policies that
    # could strand period dirs forever. The removal path's own guards (protection,
    # keep-last, safety) still apply below; keep-last there depends on
    # the VM's effective policy (see the keep-last comment in _remove_orphan_period).
    # For trigger orphan_dir only protection and safety apply: keep-last never
    # holds a folder there.
    
    # Get configuration. _stranded_accum_pass and stranded_accumulate_preview
    # read both settings again, with the same 90 / 7 defaults.
    local max_age="${RETENTION_ORPHAN_MAX_AGE_DAYS:-90}"
    local min_age="${RETENTION_ORPHAN_MIN_AGE_DAYS:-7}"
    
    # Validate configuration. stranded_accumulate_preview repeats this check
    # exactly as written (a leading zero read as octal), and _stranded_accum_pass
    # checks the pair again in base 10; change all three together.
    # 145/R1: not for trigger orphan_dir, where no age setting plays a part
    # (see $4 above), so neither their values nor their order stop the reclaim.
    if [[ "$trigger" == "orphan_dir" ]]; then
        :
    elif [[ "$min_age" -ge "$max_age" ]]; then
        log_warn "retention_module.sh" "run_orphan_retention_for_vm" \
            "Config error: RETENTION_ORPHAN_MIN_AGE_DAYS ($min_age) >= MAX_AGE_DAYS ($max_age)"
        return 1
    fi

    # Stranded accumulate chain (copilot/146 F1; see _stranded_accum_pass): the
    # flat chain and VM-root .archives that a change from accumulate to daily,
    # weekly, monthly or never left behind. For every trigger but orphan_dir
    # (below) it runs after the three checks above (each still returns before
    # it) and leaves the period-orphan handling below exactly as it was. It
    # makes two checks of its own that this function does not: it reads
    # MIN/MAX in base 10 and refuses a minimum not below the maximum (the
    # check above reads a leading zero as octal), and it is a dry run whenever
    # RETENTION_ORPHAN_DRY_RUN is 'true', whatever dry_run it is given. A
    # failed removal in it makes this function return non-zero.
    local _sa_pass_rc=0
    # 145/R1: never for trigger orphan_dir. This pass acts in the folder
    # vm_fs_name gives for the name, which is not necessarily the directory
    # being reclaimed, and ages a flat chain and a VM-root .archives from a
    # change away from accumulate. That reclaim goes by its grace period
    # alone: this tier removes its period folders, and what vmbackup wrote at
    # the directory's top level - a flat chain and a VM-root .archives among
    # it - is removed afterwards by _sd_reclaim_own (155).
    if [[ "$trigger" != "orphan_dir" ]]; then
        _stranded_accum_pass "$vm_name" "$dry_run" "$trigger" || _sa_pass_rc=1
    fi
    
    # Find orphaned periods
    # (trigger orphan_dir: every period folder of the stranded directory -
    # get_vm_periods lists real directories named YYYYMMDD, YYYY-Www or
    # YYYYMM, never a symbolic link)
    local orphans
    if [[ "$trigger" == "orphan_dir" ]]; then
        orphans=$(get_vm_periods "$od_dir" | LC_ALL=C sort)
    else
        orphans=$(get_orphaned_periods "$vm_name")
    fi
    if [[ -z "$orphans" ]]; then
        local safe_name
        if [[ "$trigger" == "orphan_dir" ]]; then
            safe_name="${od_dir#"$BACKUP_PATH"}"
        else
            safe_name=$(vm_fs_name "$vm_name") || return $?
        fi
        log_retention_action "evaluate" "$vm_name" "orphan_retention" \
            "${BACKUP_PATH}${safe_name}" "" "$policy" "" "0" \
            "" "0" "no_orphans" "$trigger" "true" "retention_module"
        return "$_sa_pass_rc"
    fi
    
    local orphan_count
    orphan_count=$(echo "$orphans" | grep -c . || true)
    log_debug "retention_module.sh" "run_orphan_retention_for_vm" \
        "$vm_name: found $orphan_count orphaned period(s) from previous policies"
    
    # Counts for the summary line (see the header). kept counts AGING orphans
    # (printed as aging=); _orp_kept counts folders a guard kept (kept=) and
    # _orp_would folders a preview named (would_remove=), by the outcome
    # _remove_orphan_period sets in _orp_outcome (its $7). _orp_gone (its $8)
    # lists, one per line, the folders a real run would already have removed,
    # which a preview's keep-last count leaves out: each folder this pass names
    # and, under the global --dry-run, the stubs, which the stub cleanup then
    # only names (_orphan_preview_stubs; with RETENTION_ORPHAN_DRY_RUN alone it
    # has really removed them). The stubs are not added for trigger orphan_dir:
    # they are skipped below, and keep-last does not apply there. For trigger
    # orphan_dir, _orp_why (its $9) receives the reason it logged for a folder
    # it kept or could not remove; that counts in no summary, but goes to the
    # reclaim's notes for the email report (_sd_done_why), as does whether the
    # folder was removed (_SD_DONE_RM).
    local deleted=0 kept=0 protected=0 failed=0
    local period_id age original_policy
    local _orp_kept=0 _orp_would=0 _orp_outcome="" _orp_gone="" _orp_why=""
    if [[ "$dry_run" == "true" && "$trigger" != "orphan_dir" ]] \
        && declare -F is_dry_run >/dev/null 2>&1 && is_dry_run; then
        _orp_gone=$(_orphan_preview_stubs "$vm_name")
        [[ -n "$_orp_gone" ]] && _orp_gone+=$'\n'
    fi
    
    for period_id in $orphans; do
        if [[ "$trigger" == "orphan_dir" ]]; then
            # 145/R1: no age is read (see $4 above). _remove_orphan_period
            # still applies protection (fail-closed), the safety check and the
            # policy refusal.
            original_policy=$(detect_period_policy "$period_id")
            # A folder the stub cleanup removed - or, in a dry run, would
            # remove - is not judged again, so a dry run names exactly what a
            # real run removes. The other triggers have no such skip: a
            # --dry-run judges a due stub leftover like any other, so it can
            # name it in a "Would remove orphan" line and count it in
            # would_remove, although a real run's sweep never sees it (the stub
            # cleanup removed it first). _orp_gone only keeps it out of the
            # keep-last count and keeps keep-last from holding it.
            _od_stub=false
            for _od_s in "${_ORPHAN_DIR_STUBS[@]}"; do
                [[ "$_od_s" == "$od_dir/$period_id" ]] && _od_stub=true
            done
            [[ "$_od_stub" == "true" ]] && continue
            log_info "retention_module.sh" "run_orphan_retention_for_vm" \
                "Orphan cleanup (trigger=orphan_dir): $od_dir/$period_id (VM '$vm_name', policy=$original_policy): the VM is not in libvirt and its grace period has run out"
            _orp_outcome=""; _orp_why=""
            if _remove_orphan_period "$vm_name" "$period_id" "$original_policy" "$dry_run" "$trigger" "$od_dir" "_orp_outcome" "$_orp_gone" "_orp_why"; then
                case "$_orp_outcome" in
                    removed) ((deleted++)) ;;
                    kept)    ((_orp_kept++)) ;;
                    named)   ((_orp_would++)); _orp_gone+="$period_id"$'\n' ;;
                esac
            else
                ((failed++))
            fi
            # 156: for the reclaim's report (_sd_reclaim_one): a folder removed,
            # or the reason the step logged for one it kept or could not remove.
            [[ "$_orp_outcome" == "removed" ]] && _SD_DONE_RM=true
            _sd_done_why "$_orp_why"
            continue
        fi
        # Use DB-based age calculation (days since last successful backup)
        age=$(calculate_orphan_age "$vm_name" "$period_id")
        original_policy=$(detect_period_policy "$period_id")
        
        if [[ "$age" -ge "$max_age" ]]; then
            # Past max age - delete
            log_info "retention_module.sh" "run_orphan_retention_for_vm" \
                "Orphan cleanup: $vm_name/$period_id (policy=$original_policy, age=${age}d >= max=${max_age}d)"
            
            _orp_outcome=""
            if _remove_orphan_period "$vm_name" "$period_id" "$original_policy" "$dry_run" "$trigger" "" "_orp_outcome" "$_orp_gone"; then
                case "$_orp_outcome" in
                    removed) ((deleted++)) ;;
                    kept)    ((_orp_kept++)) ;;
                    named)   ((_orp_would++)); _orp_gone+="$period_id"$'\n' ;;
                esac
            else
                ((failed++))
            fi
            
        elif [[ "$age" -ge "$min_age" ]]; then
            # Between min and max - aging but not yet deletable
            log_debug "retention_module.sh" "run_orphan_retention_for_vm" \
                "Orphan aging: $vm_name/$period_id (policy=$original_policy, age=${age}d, range=${min_age}-${max_age}d)"
            ((kept++))
            
        else
            # Under min age - protected from cleanup
            log_debug "retention_module.sh" "run_orphan_retention_for_vm" \
                "Orphan protected: $vm_name/$period_id (policy=$original_policy, age=${age}d < min=${min_age}d)"
            ((protected++))
        fi
    done
    
    # The summary line (see the header), when any count but failed is above zero
    if [[ "$deleted" -gt 0 || "$_orp_kept" -gt 0 || "$_orp_would" -gt 0 || "$kept" -gt 0 || "$protected" -gt 0 ]]; then
        log_info "retention_module.sh" "run_orphan_retention_for_vm" \
            "$vm_name orphan retention: deleted=$deleted aging=$kept protected=$protected failed=$failed kept=$_orp_kept would_remove=$_orp_would"
    fi
    
    [[ "$failed" -gt 0 ]] && return 1
    return "$_sa_pass_rc"
}

# Remove an orphaned period directory
# Args: $1 - vm_name
#       $2 - period_id
#       $3 - original_policy (for logging/DB)
#       $4 - dry_run
#       $5 - trigger (default orphan_retention)
#       $6 - (trigger orphan_dir only, 145/R1) the stranded backup directory
#            the folder is in - used as given, never rebuilt from the VM name
#            (a legacy-slug directory is not vm_fs_name's)
#       $7 - (optional) the NAME of the caller's variable that receives the
#            folder's outcome: removed; kept (a guard kept it: the
#            symbolic-link or unreadable-protection guard of trigger
#            orphan_dir, protection, keep-last); or named (a preview's "Would
#            remove"). Left as it was for a folder that is not there, a
#            refusal and a failure. Pass $6 empty for any other trigger.
#       $8 - (optional; read only by a preview's keep-last guard) the period
#            ids, one per line, that a real run would already have removed
#            when it reaches this folder (see the keep-last comment below)
#       $9 - (optional; trigger orphan_dir only, 156) the NAME of the caller's
#            variable that receives the reason this function logs for a
#            folder it keeps (the symbolic-link, unreadable-protection and
#            protection guards) or refuses or fails to remove (not a period
#            folder of a backup directory directly under BACKUP_PATH, the
#            safety check, a failed removal). Left as it was for any other
#            outcome, and ignored for any other trigger.
# Returns: 0 when the folder was removed, kept by a guard, named by a preview
#          or is not there; non-zero for a refusal or a failed removal
_remove_orphan_period() {
    local vm_name="$1"
    local period_id="$2"
    local original_policy="$3"
    local dry_run="$4"
    local trigger="${5:-orphan_retention}"
    local _rop_out="${7:-}" _rop_gone="${8:-}" _rop_why=""
    local safe_name base_dir
    if [[ "$trigger" == "orphan_dir" ]]; then
        # 156: $9, trigger orphan_dir only - the NAME of the caller's variable
        # that receives the reason this step logs for a folder it keeps or
        # cannot remove (left as it was otherwise).
        _rop_why="${9:-}"
        base_dir="${6:-}"
        if ! _orphan_dir_is_valid "$base_dir" \
            || [[ ! "$period_id" =~ ^[0-9]{4}-W[0-9]{2}$|^[0-9]{6}$|^[0-9]{8}$ ]]; then
            log_error "retention_module.sh" "_remove_orphan_period" \
                "Refusing to remove orphan '$period_id' of '$base_dir' for VM '$vm_name' (trigger=orphan_dir): not a period folder of a backup directory directly under BACKUP_PATH"
            [[ -n "$_rop_why" ]] && printf -v "$_rop_why" '%s' "not a period folder of a backup directory directly under BACKUP_PATH"
            return 1
        fi
    else
        safe_name=$(vm_fs_name "$vm_name") || return $?
        base_dir="${BACKUP_PATH}${safe_name}"
    fi
    local period_dir="${base_dir}/${period_id}"

    local _v3_raw _v3_rc
    _v3_raw=$(vm_configured_policy_is_known "$vm_name"; _v3_prc=$?; printf x; exit "$_v3_prc")
    _v3_rc=$?
    _v3_raw="${_v3_raw%x}"
    if [[ $_v3_rc -ne 0 ]]; then
        log_error "retention_module.sh" "_remove_orphan_period" \
            "Refusing to remove orphan $period_dir for VM '$vm_name': $(_v3_refusal_phrase "$_v3_rc" "$_v3_raw")"
        if declare -f log_retention_action >/dev/null 2>&1; then
            log_retention_action "error" "$vm_name" "orphan_period" "$period_dir" "$period_id" \
                "$_v3_raw" "0" "0" "0" "0" \
                "unknown_policy" "$trigger" "false" "orphan_retention"
        fi
        return 1
    fi
    
    # Skip if not exists
    [[ ! -d "$period_dir" ]] && return 0
    
    # 145/R1: get_vm_periods lists no symbolic link, so this guards a period
    # folder replaced by one between that listing and here: it is kept, and
    # neither it nor its target is touched.
    if [[ "$trigger" == "orphan_dir" && -L "$period_dir" ]]; then
        log_warn "retention_module.sh" "_remove_orphan_period" \
            "Keeping $period_dir (VM '$vm_name', trigger=orphan_dir): it is a symbolic link, not a period folder"
        [[ -n "$_rop_out" ]] && printf -v "$_rop_out" '%s' "kept"
        [[ -n "$_rop_why" ]] && printf -v "$_rop_why" '%s' "it is a symbolic link, not a period folder"
        return 0
    fi
    local age_days=$(calculate_any_period_age "$period_id")
    local freed_bytes=$(du -sb "$period_dir" 2>/dev/null | cut -f1 || echo 0)
    local max_age="${RETENTION_ORPHAN_MAX_AGE_DAYS:-90}"
    # 145/R1: for trigger orphan_dir no age setting decides anything, and its
    # retention_events rows must be written whatever those settings hold (the
    # writer puts these numbers into its INSERT unquoted, so a value that is
    # not a number would lose the row). Its rows carry the grace period
    # (RETENTION_ORPHAN_DIR_GRACE_DAYS, the limit that decided; 0 when not a
    # valid value) as retention_limit, the folder's period age as age_days
    # and its size as freed_bytes - each 0 when it cannot be read as a number.
    if [[ "$trigger" == "orphan_dir" ]]; then
        max_age="${RETENTION_ORPHAN_DIR_GRACE_DAYS-7}"
        [[ "$max_age" =~ ^[1-9][0-9]{0,5}$ ]] || max_age=0
        [[ "$age_days" =~ ^-?[0-9]+$ ]] || age_days=0
        [[ "$freed_bytes" =~ ^[0-9]+$ ]] || freed_bytes="${freed_bytes%%[!0-9]*}"
        [[ -n "$freed_bytes" ]] || freed_bytes=0
    fi
    
    # Protection check: refuse to delete if any chain in this period is protected
    # 145/R1: for trigger orphan_dir the flag is read once and fail-closed - a
    # missing catalogue or a failed query keeps the folder, where
    # _is_period_protected (every other trigger) reads both as not protected.
    local _od_prot=false _od_pc="" _od_prc=0
    if [[ "$trigger" == "orphan_dir" ]]; then
        _od_pc=$(sqlite_get_protected_chain_count "${VMBACKUP_DB:-${BACKUP_PATH%/}/_state/vmbackup.db}" "$vm_name" "$period_id")
        _od_prc=$?
        if [[ $_od_prc -ne 0 || ! "$_od_pc" =~ ^[0-9]+$ ]]; then
            log_warn "retention_module.sh" "_remove_orphan_period" \
                "Keeping orphan $period_dir (VM '$vm_name', trigger=orphan_dir): its protection flag cannot be read from the catalogue (rc $_od_prc) - treated as protected (fail-closed)"
            if declare -f log_retention_action >/dev/null 2>&1; then
                log_retention_action "skip" "$vm_name" "orphan_period" "$period_dir" "$period_id" \
                    "$original_policy" "$max_age" "1" "$age_days" "0" \
                    "protection_unreadable" "$trigger" "true" "orphan_retention"
            fi
            [[ -n "$_rop_out" ]] && printf -v "$_rop_out" '%s' "kept"
            [[ -n "$_rop_why" ]] && printf -v "$_rop_why" '%s' "its protection flag cannot be read from the catalogue"
            return 0
        fi
        [[ "$_od_pc" =~ ^0+$ ]] || _od_prot=true
    elif _is_period_protected "$vm_name" "$period_id"; then
        _od_prot=true
    fi
    if [[ "$_od_prot" == "true" ]]; then
        log_info "retention_module.sh" "_remove_orphan_period" \
            "Skipping protected orphan period: $vm_name/$period_id (purge_eligible=0)"
        if declare -f log_retention_action >/dev/null 2>&1; then
            log_retention_action "skip" "$vm_name" "orphan_period" "$period_dir" "$period_id" \
                "$original_policy" "$max_age" "1" "$age_days" "0" \
                "protected" "$trigger" "true" "orphan_retention"
        fi
        [[ -n "$_rop_out" ]] && printf -v "$_rop_out" '%s' "kept"
        [[ -n "$_rop_why" ]] && printf -v "$_rop_why" '%s' "protected"
        return 0
    fi
    
    # Keep-last guard: refuse to delete the VM's last period folder, but only
    # where the period count decides. That turns on the EFFECTIVE policy
    # (get_vm_rotation_policy, not $original_policy):
    #  - daily/weekly/monthly, or an empty/unexpected result: the count decides.
    #  - never: not held. ON PURPOSE (operator decision) the last folder is left
    #    to the other guards even when it is the VM's last remaining backup on
    #    disk.
    #  - accumulate: not held while the probe below finds a *.data file at the
    #    VM root; if it finds none or fails, the count decides. It is a presence
    #    check, not proof of a current or restorable chain. LIVE-CHAIN TEST: the
    #    same find as run_retention_for_vm's accumulate branch and
    #    _stranded_live_chain_test (the candidate test of the stranded-accumulate
    #    pass, which also lists a stranded flat chain's *.data files with it);
    #    change all three together.
    #    Preview exception (_k1_pv_decides): under the global --dry-run, for a
    #    VM the run skips whose flat chain has reached ACCUMULATE_HARD_LIMIT
    #    (_orphan_preview_limit_archives), a real run has already archived that
    #    chain in pre_backup_hook (_check_accumulate_limit_pre_backup), which a
    #    dry run skips. So the count decides there after all, unless a second
    #    probe finds a root *.data file the archive leaves behind: one outside
    #    the *.data classes _archive_chain_files (vmbackup.sh) moves -
    #    *.full.data, *.copy.data, *.inc.virtnbdbackup.*.data. Those three are
    #    a COPY of that function's list; change the two together. The second
    #    probe is a fourth, narrowed variant of the LIVE-CHAIN TEST find.
    # An excluded VM is handled as never: get_vm_rotation_policy resolves an
    # EXCLUDE_PATTERNS match to never before any per-VM override is read. That is
    # a consequence of the lookup, not part of the operator decision above.
    # Trigger orphan_dir (145/R1) is never held, whatever the policy (below).
    # FF-117 fail-closed: count VALID period dirs via get_vm_periods (see
    # _remove_period), not every subdir, so a stray non-period dir cannot mask the
    # last real period. Where the count decides, get_vm_periods failure -> 0 ->
    # refuse.
    # In a preview ($4 true) a dry run has removed nothing, so where the guard
    # decides it counts the period folders less those in $8 (_k1_hold_count),
    # the ones a real run would already have removed by now, and does not hold
    # a folder that is itself in $8 (_k1_gone): a real run would not find it.
    # So the preview keeps the folder a real run keeps (but see the caveat at
    # the dry-run branch below). The "Keep-last does not hold" INFO line below
    # reports only a policy or trigger exemption (_k1_count_decides false), by
    # the on-disk count.
    local total_periods_orphan
    total_periods_orphan=$(get_vm_periods "$base_dir" | grep -c . || true)
    local _k1_policy _k1_flat _k1_reason="" _k1_count_decides=true _k1_pv_decides=false
    _k1_policy=$(get_vm_rotation_policy "$vm_name")
    case "$_k1_policy" in
        never)
            _k1_count_decides=false
            _k1_reason="the policy keeps no live backup"
            ;;
        accumulate)
            if _k1_flat=$(find "$base_dir" -maxdepth 1 -type f -name "*.data" 2>/dev/null) \
                && [[ -n "$_k1_flat" ]]; then
                _k1_count_decides=false
                _k1_reason="a *.data file is present at the VM root"
            fi
            if [[ "$_k1_count_decides" != "true" && "$dry_run" == "true" && "$trigger" == "skipped" ]] \
                && declare -F is_dry_run >/dev/null 2>&1 && is_dry_run \
                && _orphan_preview_limit_archives "$base_dir"; then
                _k1_pv_decides=true
                if _k1_flat=$(find "$base_dir" -maxdepth 1 -type f -name "*.data" \
                        ! -name "*.full.data" ! -name "*.copy.data" \
                        ! -name "*.inc.virtnbdbackup.*.data" 2>/dev/null) \
                    && [[ -n "$_k1_flat" ]]; then
                    _k1_pv_decides=false
                fi
            fi
            ;;
    esac
    # 145/R1: trigger orphan_dir - the directory's VM is no longer in libvirt,
    # so there is no live backup for keep-last to protect and none can ever be
    # made; its last period folder goes like any other (brief 145 condition 6).
    if [[ "$trigger" == "orphan_dir" ]]; then
        _k1_count_decides=false
        _k1_reason="its VM is no longer in libvirt, so there is no live backup for keep-last to protect"
    fi
    local _k1_hold_count="${total_periods_orphan:-0}" _k1_p="" _k1_gone=false _k1_decides="$_k1_count_decides"
    [[ "$_k1_pv_decides" == "true" ]] && _k1_decides=true
    if [[ "$dry_run" == "true" && "$_k1_decides" == "true" && -n "$_rop_gone" ]]; then
        [[ $'\n'"$_rop_gone"$'\n' == *$'\n'"$period_id"$'\n'* ]] && _k1_gone=true
        _k1_hold_count=0
        while IFS= read -r _k1_p; do
            [[ -n "$_k1_p" ]] || continue
            [[ $'\n'"$_rop_gone"$'\n' == *$'\n'"$_k1_p"$'\n'* ]] && continue
            _k1_hold_count=$((_k1_hold_count + 1))
        done <<< "$(get_vm_periods "$base_dir")"
    fi
    if [[ "$_k1_decides" == "true" && "$_k1_gone" != "true" && "${_k1_hold_count:-0}" -le 1 ]]; then
        log_warn "retention_module.sh" "_remove_orphan_period" \
            "Refusing to delete last period for $vm_name: $period_id"
        if declare -f log_retention_action >/dev/null 2>&1; then
            log_retention_action "skip" "$vm_name" "orphan_period" "$period_dir" "$period_id" \
                "$original_policy" "$max_age" "1" "$age_days" "0" \
                "last_period" "$trigger" "true" "orphan_retention"
        fi
        [[ -n "$_rop_out" ]] && printf -v "$_rop_out" '%s' "kept"
        return 0
    fi
    if [[ "$_k1_count_decides" != "true" && "${total_periods_orphan:-0}" -le 1 ]]; then
        log_info "retention_module.sh" "_remove_orphan_period" \
            "Keep-last does not hold $vm_name/$period_id under policy '$_k1_policy': $_k1_reason"
    fi

    # Safety check (reuse existing function)
    if declare -f _is_safe_to_remove >/dev/null 2>&1; then
        if ! _is_safe_to_remove "$period_dir"; then
            log_error "retention_module.sh" "_remove_orphan_period" \
                "Safety check failed for orphan: $period_dir"
            [[ -n "$_rop_why" ]] && printf -v "$_rop_why" '%s' "Safety check failed"
            return 1
        fi
    fi
    
    # FF-185: dry-run mode — AFTER all guards, so an orphan any guard above
    # refuses is not previewed. A dry run removes nothing; the keep-last guard
    # above allows for what a real run would already have removed or archived
    # ($8; the preview exception for a chain at ACCUMULATE_HARD_LIMIT).
    # Caveat (901 OBS-10): under a global dry run it does not allow for the
    # periods count-based retention removes before this pass, which matters
    # only with a retention limit of 0; there the preview can still
    # over-predict by one folder.
    if [[ "$dry_run" == "true" ]]; then  # [DRY-RUN-KEEPER: local-param polarity preserved, see 109-phase7-spec.md §1.3.3]
        log_info "retention_module.sh" "_remove_orphan_period" \
            "[DRY RUN] Would remove orphan: $period_dir (policy=$original_policy, ${freed_bytes} bytes, ${age_days} days old)"
        if declare -f log_retention_action >/dev/null 2>&1; then
            log_retention_action "delete" "$vm_name" "orphan_period" "$period_dir" "$period_id" \
                "$original_policy" "$max_age" "1" "$age_days" "$freed_bytes" \
                "" "$trigger" "dry_run" "orphan_retention"
        fi
        [[ -n "$_rop_out" ]] && printf -v "$_rop_out" '%s' "named"
        return 0
    fi
    
    # Mark chains as deleted in SQLite BEFORE removal
    if declare -f sqlite_mark_chain_deleted >/dev/null 2>&1; then
        sqlite_mark_chain_deleted "$vm_name" "$period_id" "." "retention_orphan"
        log_debug "retention_module.sh" "_remove_orphan_period" \
            "Marked orphan chains as deleted: $vm_name/$period_id (policy=$original_policy)"
    fi
    
    # Actually remove
    log_info "retention_module.sh" "_remove_orphan_period" \
        "Removing orphan period: $period_dir (policy=$original_policy)"
    
    if rm -rf "$period_dir"; then
        # Log success
        if declare -f log_retention_action >/dev/null 2>&1; then
            log_retention_action "delete" "$vm_name" "orphan_period" "$period_dir" "$period_id" \
                "$original_policy" "$max_age" "0" "$age_days" "$freed_bytes" \
                "" "$trigger" "true" "orphan_retention"
        fi
        
        if declare -f log_file_operation >/dev/null 2>&1; then
            log_file_operation "delete" "$vm_name" "$period_dir" "" \
                "directory" "Orphan retention (was $original_policy)" "_remove_orphan_period" "true" "" "$freed_bytes"
        fi
        [[ -n "$_rop_out" ]] && printf -v "$_rop_out" '%s' "removed"
        
        return 0
    else
        log_error "retention_module.sh" "_remove_orphan_period" \
            "Failed to remove orphan: $period_dir"
        [[ -n "$_rop_why" ]] && printf -v "$_rop_why" '%s' "Failed to remove"
        return 1
    fi
}

# Read-only preview helper for run_orphan_retention_for_vm under the global
# --dry-run (any trigger but orphan_dir): prints, one per line, the period ids
# in $1's backup folder that _remove_empty_period_dirs removes as stubs in a
# real run and only names in a dry run, so a preview's keep-last count can
# leave them out. It repeats that function's period listing and stub test
# (get_vm_periods; the BACKUP_PATH and period-id checks; no top-level *.data
# file, a failed find keeping the folder; no .archives/) and removes, logs and
# records nothing. COPY: change the two together.
# Args: $1 - vm_name
# Returns: 0 always; prints nothing when the folder cannot be resolved
_orphan_preview_stubs() {
    local vm_name="$1"
    local safe_name vm_dir periods period_id period_dir _data_out data_count
    [[ -n "${BACKUP_PATH:-}" ]] || return 0
    safe_name=$(vm_fs_name "$vm_name" 2>/dev/null) || return 0
    vm_dir="${BACKUP_PATH}${safe_name}"
    [[ -d "$vm_dir" ]] || return 0
    periods=$(get_vm_periods "$vm_dir")
    [[ -z "$periods" ]] && return 0
    while IFS= read -r period_id; do
        [[ -z "$period_id" ]] && continue
        period_dir="${vm_dir}/${period_id}"
        [[ -d "$period_dir" ]] || continue
        [[ "$period_dir" == "${BACKUP_PATH}"* ]] || continue
        [[ "$period_id" =~ ^[0-9]{4}-W[0-9]{2}$|^[0-9]{6}$|^[0-9]{8}$ ]] || continue
        if ! _data_out=$(find "$period_dir" -maxdepth 1 -type f -name '*.data' 2>/dev/null); then
            continue
        fi
        data_count=$(printf '%s\n' "$_data_out" | grep -c . || true)
        [[ "${data_count:-0}" -gt 0 ]] && continue
        [[ -d "${period_dir}/.archives" ]] && continue
        printf '%s\n' "$period_id"
    done <<< "$periods"
    return 0
}

# Read-only preview helper for the keep-last guard's preview exception in
# _remove_orphan_period: succeeds when the flat chain in $1, a VM's backup
# folder, has reached ACCUMULATE_HARD_LIMIT restore points - the depth at which
# a real run archives it before the VM's backup (pre_backup_hook), which a dry
# run does not do. It repeats get_restore_point_count's count (vmbackup.sh: one
# for a *.full.data or *.copy.data file, plus one per distinct incremental
# level) and _check_accumulate_limit_pre_backup's test
# (modules/vmbackup_integration.sh: depth >= ACCUMULATE_HARD_LIMIT, default
# 365). Neither original points back here; change the three together.
# Args: $1 - the VM's backup folder
# Returns: 0 when the depth has reached the limit, non-zero otherwise
_orphan_preview_limit_archives() {
    local vm_dir="$1"
    local hard_limit=${ACCUMULATE_HARD_LIMIT:-365}
    local chain_depth=0 inc_levels=0
    if [[ -d "$vm_dir" ]]; then
        if find "$vm_dir" -maxdepth 1 -type f \( -name "*.full.data" -o -name "*.copy.data" \) -print -quit 2>/dev/null | grep -q .; then
            chain_depth=1
        fi
        inc_levels=$(find "$vm_dir" -maxdepth 1 -type f -name "*.inc.virtnbdbackup.*.data" 2>/dev/null \
            | sed -n 's/.*\.inc\.virtnbdbackup\.\([0-9]*\)\.data$/\1/p' \
            | sort -un | wc -l)
        chain_depth=$((chain_depth + inc_levels))
    fi
    [[ "$chain_depth" -ge "$hard_limit" ]] 2>/dev/null
}

# NOTE: Accumulate limit checking moved to pre_backup_hook() in vmbackup_integration.sh
# This ensures chain is archived and full backup forced BEFORE backup runs
# See: _check_accumulate_limit_pre_backup()

#################################################################################
# PERIOD REMOVAL
#################################################################################

# Remove a period directory (with safety checks)
# Args: $1 - vm_name
#       $2 - period_id
#       $3 - dry_run
#       $4 - skip_keep_last (true|false, default: false)
#            Set true only for --prune all (operator wants everything gone)
#       $5 - caller (retention|prune, default: retention)
#            Controls DB status values
# Returns: 0 on success, 1 on error
_remove_period() {
    local vm_name="$1"
    local period_id="$2"
    local dry_run="$3"
    local skip_keep_last="${4:-false}"
    local caller="${5:-retention}"
    local trigger="${6:-post_backup}"
    local safe_name
    safe_name=$(vm_fs_name "$vm_name") || return $?
    local period_dir="${BACKUP_PATH}${safe_name}/${period_id}"

    local _v3_raw _v3_rc
    _v3_raw=$(vm_configured_policy_is_known "$vm_name"; _v3_prc=$?; printf x; exit "$_v3_prc")
    _v3_rc=$?
    _v3_raw="${_v3_raw%x}"
    if [[ $_v3_rc -ne 0 ]]; then
        log_error "retention_module.sh" "_remove_period" \
            "Refusing to remove $period_dir for VM '$vm_name': $(_v3_refusal_phrase "$_v3_rc" "$_v3_raw")"
        log_retention_action "error" "$vm_name" "period" "$period_dir" "$period_id" \
            "$_v3_raw" "0" "0" "0" "0" \
            "unknown_policy" "$trigger" "false" "$caller"
        return 1
    fi
    
    # Skip if not exists
    [[ ! -d "$period_dir" ]] && return 0
    
    local policy=$(get_vm_rotation_policy "$vm_name")
    local retention_limit=$(get_retention_limit "$policy")
    local current_count=$(count_vm_periods "$vm_name")
    # Age from the folder's own name, never the VM's current policy: a folder
    # named in another policy's format (left by a policy change, or named by
    # --prune period:) is misread by that policy's parser (146-F5).
    local age_days=$(calculate_any_period_age "$period_id")
    local freed_bytes=$(du -sb "$period_dir" 2>/dev/null | cut -f1 || echo 0)
    
    # Protection check: refuse to delete if any chain in this period is protected
    if _is_period_protected "$vm_name" "$period_id"; then
        log_info "retention_module.sh" "_remove_period" \
            "Skipping protected period: $vm_name/$period_id (purge_eligible=0)"
        log_retention_action "skip" "$vm_name" "period" "$period_dir" "$period_id" \
            "$policy" "$retention_limit" "$current_count" "$age_days" "0" \
            "protected" "$trigger" "true" "$caller"
        return 0
    fi
    
    # Keep-last guard: refuse to delete the last period for a VM
    # Can be overridden by skip_keep_last (--prune all)
    if [[ "$skip_keep_last" != "true" ]]; then
        # FF-117 fail-closed: count VALID period dirs (strict format) via
        # get_vm_periods, not every subdir — a stray non-period dir (lost+found,
        # hidden artefact) must not inflate the count past 1 and let the last REAL
        # period be deleted. get_vm_periods failure -> empty -> 0 -> <=1 -> refuse.
        local total_periods
        total_periods=$(get_vm_periods "${BACKUP_PATH}${safe_name}" | grep -c . || true)
        if [[ "${total_periods:-0}" -le 1 ]]; then
            log_warn "retention_module.sh" "_remove_period" \
                "Refusing to delete last period for $vm_name: $period_id"
            log_retention_action "skip" "$vm_name" "period" "$period_dir" "$period_id" \
                "$policy" "$retention_limit" "$current_count" "$age_days" "0" \
                "last_period" "$trigger" "true" "$caller"
            return 0
        fi
    fi

    # Safety check
    if ! _is_safe_to_remove "$period_dir"; then
        log_error "retention_module.sh" "_remove_period" "Safety check failed: $period_dir"
        log_retention_action "error" "$vm_name" "period" "$period_dir" "$period_id" \
            "$policy" "$retention_limit" "$current_count" "$age_days" "0" \
            "safety_check_failed" "$trigger" "false" "$caller"
        return 1
    fi
    
    # Dry run mode (after all checks — report reflects what would actually happen)
    if [[ "$dry_run" == "true" ]]; then  # [DRY-RUN-KEEPER: local-param polarity preserved, see 109-phase7-spec.md §1.3.3]
        log_info "retention_module.sh" "_remove_period" \
            "[DRY RUN] Would remove: $period_dir (${freed_bytes} bytes, ${age_days} days old)"
        log_retention_action "delete" "$vm_name" "period" "$period_dir" "$period_id" \
            "$policy" "$retention_limit" "$current_count" "$age_days" "$freed_bytes" \
            "" "$trigger" "dry_run" "$caller"
        return 0
    fi
    
    # Determine target status based on caller
    local target_status="deleted"
    [[ "$caller" == "prune" ]] && target_status="purged"
    
    # G4: Mark active chain in chain_health BEFORE removal
    if declare -f sqlite_mark_chain_deleted >/dev/null 2>&1; then
        sqlite_mark_chain_deleted "$vm_name" "$period_id" "." "$caller" "$target_status"
        log_debug "retention_module.sh" "_remove_period" \
            "Marked chain as $target_status in chain_health: $vm_name/$period_id"
    fi
    
    # Log chain event for the active chain (Gap 1 fix)
    # Event name matches target_status: chain_deleted (retention) or chain_purged (prune)
    # Use active-only bytes (period total minus archives) to avoid inflating the event
    local active_chain_bytes="$freed_bytes"
    local _archives_dir="${period_dir}/.archives"
    if [[ -d "$_archives_dir" ]]; then
        local _archive_bytes
        _archive_bytes=$(du -sb "$_archives_dir" 2>/dev/null | cut -f1 || echo 0)
        active_chain_bytes=$(( freed_bytes - _archive_bytes ))
        (( active_chain_bytes < 0 )) && active_chain_bytes=0
    fi
    if declare -f sqlite_log_chain_event >/dev/null 2>&1; then
        sqlite_log_chain_event "chain_${target_status}" "$vm_name" "" "$period_id" \
            "$period_dir" "." "" "$active_chain_bytes" "$caller"
    fi
    
    # Log chain events for each archived chain (Gap 2 fix)
    if declare -f sqlite_log_chain_event >/dev/null 2>&1; then
        local archives_dir="${period_dir}/.archives"
        if [[ -d "$archives_dir" ]]; then
            local chain_dir
            for chain_dir in "$archives_dir"/chain-*; do
                [[ -d "$chain_dir" ]] || continue
                local chain_name
                chain_name=$(basename "$chain_dir")
                local chain_bytes
                chain_bytes=$(du -sb "$chain_dir" 2>/dev/null | cut -f1 || echo 0)
                sqlite_log_chain_event "chain_${target_status}" "$vm_name" "$chain_name" "$period_id" \
                    "$chain_dir" ".archives/$chain_name" "" "$chain_bytes" "$caller"
            done
        fi
    fi
    
    # Actually remove
    log_info "retention_module.sh" "_remove_period" "Removing period: $period_dir"
    
    rm -rf "$period_dir" || {
        log_error "retention_module.sh" "_remove_period" "Failed to remove: $period_dir"
        log_retention_action "error" "$vm_name" "period" "$period_dir" "$period_id" \
            "$policy" "$retention_limit" "$current_count" "$age_days" "0" \
            "rm_failed" "$trigger" "false" "$caller"
        return 1
    }
    
    log_retention_action "delete" "$vm_name" "period" "$period_dir" "$period_id" \
        "$policy" "$retention_limit" "$current_count" "$age_days" "$freed_bytes" \
        "" "$trigger" "true" "$caller"
    
    log_file_operation "delete" "$vm_name" "$period_dir" "" \
        "directory" "${caller^} cleanup" "_remove_period" "true" "" "$freed_bytes"
    
    # Log period_deleted lifecycle event (Gap 3 fix)
    if declare -f log_period_lifecycle >/dev/null 2>&1; then
        log_period_lifecycle "period_deleted" "$vm_name" "$period_id" "$policy" \
            "$period_dir" "" "" "0" "0" "$freed_bytes" "" "" "0"
    fi
    
    return 0
}

#################################################################################
# STUB-PERIOD REMOVAL (Bug 1 fix; called from skip/exclude/post-backup paths
# and the stranded-directory reclaim, trigger orphan_dir)
#
# Removes period directories that contain zero top-level *.data files AND no
# .archives/ subdirectory. Bypasses _remove_period because its keep-last and
# protected-period guards are both wrong for stubs.
#
# COPY: _orphan_preview_stubs repeats the period listing and stub test below,
# read-only, so a --dry-run preview of the leftover-folder sweep can allow for
# the stubs a real run removes first; change the two together.
#
# DB writes (audit pattern):
#   1. log_retention_action "remove_stub" -> retention_events
#   2. sqlite_mark_chain_deleted_if_exists -> chain_health (UPDATE-only;
#                                            no phantom rows for pure stubs)
#   3. log_period_lifecycle "period_deleted" -> period_events
#                                              (closes the period_created
#                                               emitted by pre_backup_hook on
#                                               period boundary)
#   4. log_file_operation "delete" -> file_operations (size_override path,
#                                                     source already gone)
#
# Note: chain_events is intentionally NOT emitted -- stubs have no chain
# content. chain_history audit stream stays clean.
#
# Args: $1 - vm_name
#       $2 - trigger (skipped|excluded|orphan_dir|post_backup)
#       $3 - (trigger orphan_dir only, 145/R1) the stranded backup directory,
#            used as given - never a path rebuilt from the VM name. For that
#            trigger the empty-marker reap below is skipped (it would change
#            period folders the orphan tier then keeps), and each stub removed
#            or previewed is noted in _ORPHAN_DIR_STUBS.
# Returns: 0 always
_remove_empty_period_dirs() {
    local vm_name="$1"
    local trigger="$2"
    local safe_name vm_dir
    if [[ "$trigger" == "orphan_dir" ]]; then
        vm_dir="${3:-}"
        if ! _orphan_dir_is_valid "$vm_dir"; then
            log_error "retention_module.sh" "_remove_empty_period_dirs" \
                "Refusing stub cleanup for VM '$vm_name' (trigger=orphan_dir): '$vm_dir' is not a backup directory directly under BACKUP_PATH"
            _SD_DONE_REFUSED=true
            _sd_done_why "'$vm_dir' is not a backup directory directly under BACKUP_PATH"
            return 0
        fi
    else
        safe_name=$(vm_fs_name "$vm_name") || return $?
        vm_dir="${BACKUP_PATH:?BACKUP_PATH must be set}${safe_name}"
    fi
    [[ -d "$vm_dir" ]] || return 0

    local periods
    # UNI-007 (Phase 3): consumes lib/period.sh::get_vm_periods. vm_dir already
    # resolved at function top.
    periods=$(get_vm_periods "$vm_dir")
    [[ -z "$periods" ]] && return 0

    local period_id period_dir data_count freed_bytes policy
    while IFS= read -r period_id; do
        [[ -z "$period_id" ]] && continue
        period_dir="${vm_dir}/${period_id}"
        [[ -d "$period_dir" ]] || continue

        # Defence in depth -- refuse to operate outside BACKUP_PATH.
        [[ "$period_dir" == "${BACKUP_PATH}"* ]] || continue
        [[ "$period_id" =~ ^[0-9]{4}-W[0-9]{2}$|^[0-9]{6}$|^[0-9]{8}$ ]] || continue

        # B4/CLEAN-01 self-heal: reap empty .chain-* markers minted by the old
        # broken archiver. They sit INSIDE populated periods (the period still
        # holds .copy.data), so the stub check below never reaches them -- hook
        # here, before it. Content-test: reap a .chain-* dir only if it holds no
        # *.data and no *.xml anywhere beneath; never touch .archives/ or a
        # non-empty marker. Honour dry-run. Skipped for trigger orphan_dir
        # (see $3 above).
        local _b4_marker
        while IFS= read -r _b4_marker; do
            [[ -z "$_b4_marker" ]] && continue
            # FF-118 fail-closed: keep the marker on a find ERROR too — a failed
            # find must never be read as "nothing beneath" and reap a populated
            # marker on storage error. (`if !` tests the rc directly.)
            local _mk_out
            if ! _mk_out=$(find "$_b4_marker" -type f \( -name '*.data' -o -name '*.xml' \) -print -quit 2>/dev/null); then
                continue
            fi
            [[ -n "$_mk_out" ]] && continue
            if is_dry_run; then
                log_info "retention_module.sh" "_remove_empty_period_dirs" \
                    "[DRY-RUN] Would reap empty chain marker: $_b4_marker (trigger=$trigger)"
            else
                log_info "retention_module.sh" "_remove_empty_period_dirs" \
                    "Reaping empty chain marker: $_b4_marker (trigger=$trigger)"
                rm -rf "$_b4_marker" 2>/dev/null || true
            fi
        done < <([[ "$trigger" == "orphan_dir" ]] || find "$period_dir" -maxdepth 1 -type d -name '.chain-*' 2>/dev/null)

        # Stub criterion: zero top-level *.data files AND no .archives/ subdir
        # (chain history under .archives/ must be preserved).
        # FF-118 fail-closed: a find ERROR (I/O error / permission loss on a
        # degrading mount) must NOT read as "empty" and rm -rf a populated period.
        local _data_out
        if ! _data_out=$(find "$period_dir" -maxdepth 1 -type f -name '*.data' 2>/dev/null); then
            log_warn "retention_module.sh" "_remove_empty_period_dirs" \
                "find failed on $period_dir — keeping period (fail-closed)"
            continue
        fi
        data_count=$(printf '%s\n' "$_data_out" | grep -c . || true)
        [[ "${data_count:-0}" -gt 0 ]] && continue
        [[ -d "${period_dir}/.archives" ]] && continue

        freed_bytes=$(du -sb "$period_dir" 2>/dev/null | cut -f1)
        freed_bytes="${freed_bytes:-0}"

        policy=$(detect_period_policy "$period_id" 2>/dev/null || echo "")
        [[ "$trigger" == "orphan_dir" ]] && _ORPHAN_DIR_STUBS+=("$period_dir")

        if is_dry_run; then
            log_info "retention_module.sh" "_remove_empty_period_dirs" \
                "[DRY-RUN] Would remove stub: $period_dir (${freed_bytes}B, trigger=$trigger)"
            log_retention_action "remove_stub" "$vm_name" "period" \
                "$period_dir" "$period_id" "$policy" "" "" "" "$freed_bytes" \
                "" "$trigger" "dry_run" "_remove_empty_period_dirs"
            continue
        fi

        log_info "retention_module.sh" "_remove_empty_period_dirs" \
            "Removing stub period: $period_dir (${freed_bytes}B, trigger=$trigger)"
        if rm -rf "$period_dir"; then
            [[ "$trigger" == "orphan_dir" ]] && _SD_DONE_RM=true
            log_retention_action "remove_stub" "$vm_name" "period" \
                "$period_dir" "$period_id" "$policy" "" "" "" "$freed_bytes" \
                "" "$trigger" "true" "_remove_empty_period_dirs"
            declare -f sqlite_mark_chain_deleted_if_exists >/dev/null 2>&1 && \
                sqlite_mark_chain_deleted_if_exists "$vm_name" \
                    "$period_id" "." "$trigger" "deleted"
            declare -f log_period_lifecycle >/dev/null 2>&1 && \
                log_period_lifecycle "period_deleted" "$vm_name" \
                    "$period_id" "$policy" "$period_dir" "" "" \
                    "0" "0" "$freed_bytes" "" "" "0"
            declare -f log_file_operation >/dev/null 2>&1 && \
                log_file_operation "delete" "$vm_name" "$period_dir" "" \
                    "directory" "stub remediation ($trigger)" \
                    "_remove_empty_period_dirs" "true" "" "$freed_bytes"
        else
            log_error "retention_module.sh" "_remove_empty_period_dirs" \
                "Failed to remove stub: $period_dir"
            log_retention_action "error" "$vm_name" "period" \
                "$period_dir" "$period_id" "$policy" "" "" "" "0" \
                "rm_failed" "$trigger" "false" "_remove_empty_period_dirs"
            [[ "$trigger" == "orphan_dir" ]] && _sd_done_why "Failed to remove"
        fi
    done <<< "$periods"
    return 0
}

#################################################################################
# UNBACKED-VM RETENTION WRAPPER (Bug 2 fix)
#
# Runs retention for a VM that was not backed up this session
# (skipped, excluded by policy=never, or VM-no-longer-in-libvirt).
#
# CRITICAL ORDERING:
# _remove_empty_period_dirs MUST run BEFORE run_retention_for_vm. Otherwise
# the just-mkdir'd empty W## stub at vmbackup.sh inflates the period count
# by 1 and causes run_retention_for_vm to delete one too many populated
# periods (e.g. RETENTION_WEEKS=4 at exact limit + skip crossing boundary
# -> 3 populated periods after, not 4).
# (Trigger orphan_dir runs no run_retention_for_vm at all; see below.)
#
# Honours DRY_RUN by passing through to inner functions which already log
# "[DRY-RUN] would..." lines. The orphan tier (run_orphan_retention_for_vm:
# its period folders and the stranded-accumulate pass) is also a dry run
# when RETENTION_ORPHAN_DRY_RUN is 'true', for every trigger, orphan_dir
# included. The stub cleanup and the count-based pass follow DRY_RUN only.
#
# Args: $1 - vm_name
#       $2 - trigger (skipped|excluded|orphan_dir)
#       $3 - (trigger orphan_dir only) the stranded backup directory itself
# Returns: 0 always
#
# 145/R1 - trigger orphan_dir (run_stranded_dir_reclaim: a directory whose VM
# is no longer in libvirt and whose grace period has run out): everything
# acts in directory $3 as given, never in a path rebuilt from the VM name.
# The grace period alone has decided: no age setting plays a part (see
# run_orphan_retention_for_vm). Nothing is removed unless orphan retention is
# enabled (RETENTION_ORPHAN_ENABLED) and the configured policy for the name is
# recognised. Then: (1) the stub cleanup; (2) NO count-based pass - it
# removes by count and keeps folders, and its accumulate branch acts outside
# period folders; (3) the orphan tier over EVERY period folder, whatever its
# format or age: keep-last off, the protection flag read fail-closed, the
# safety check, and no stranded-accumulate pass (this wrapper touches nothing
# but period folders; what vmbackup wrote at the directory's top level is
# removed by its caller afterwards - _sd_reclaim_one, step 4b). The orphan
# tier gets the same dry run as for skipped and excluded VMs: the session's
# own, or true under RETENTION_ORPHAN_DRY_RUN.
run_retention_for_unbacked_vm() {
    local vm_name="$1"
    local trigger="$2"
    local dry_run="${DRY_RUN:-false}" orphan_dry_run="${DRY_RUN:-false}"
    [[ "${RETENTION_ORPHAN_DRY_RUN:-false}" == "true" ]] && orphan_dry_run=true
    if [[ "$trigger" == "orphan_dir" ]]; then
        local od_dir="${3:-}" od_why="" _v3_raw="" _v3_rc=0
        if ! _orphan_dir_is_valid "$od_dir"; then
            od_why="it is not a backup directory directly under BACKUP_PATH"
        elif [[ "${RETENTION_ORPHAN_ENABLED:-true}" != "true" ]]; then
            od_why="orphan retention is disabled (RETENTION_ORPHAN_ENABLED)"
        else
            _v3_raw=$(vm_configured_policy_is_known "$vm_name"; _v3_prc=$?; printf x; exit "$_v3_prc")
            _v3_rc=$?
            _v3_raw="${_v3_raw%x}"
            [[ $_v3_rc -eq 0 ]] || od_why="$(_v3_refusal_phrase "$_v3_rc" "$_v3_raw")"
        fi
        if [[ -n "$od_why" ]]; then
            log_error "retention_module.sh" "run_retention_for_unbacked_vm" \
                "Refusing to reclaim backup directory '$od_dir' of VM '$vm_name' (trigger=orphan_dir): $od_why - nothing in it is removed"
            _SD_DONE_REFUSED=true
            _sd_done_why "$od_why"
            return 0
        fi
        _ORPHAN_DIR_STUBS=()
        # 1) Stub cleanup, in that directory.
        declare -f _remove_empty_period_dirs >/dev/null 2>&1 && \
            _remove_empty_period_dirs "$vm_name" "$trigger" "$od_dir"
        # 2) No count-based pass (see above).
        # 3) The orphan tier over every period folder in that directory.
        declare -f run_orphan_retention_for_vm >/dev/null 2>&1 && \
            run_orphan_retention_for_vm "$vm_name" "$orphan_dry_run" "$trigger" "$od_dir"
        _ORPHAN_DIR_STUBS=()
        return 0
    fi

    # 1) Stub cleanup FIRST -- so retention math sees only populated periods.
    declare -f _remove_empty_period_dirs >/dev/null 2>&1 && \
        _remove_empty_period_dirs "$vm_name" "$trigger"

    # 2) Active retention (early-returns on policy=never; for accumulate it runs
    #    only the ACCUMULATE_RETAIN_POINTS archived-chain cap).
    declare -f run_retention_for_vm >/dev/null 2>&1 && \
        run_retention_for_vm "$vm_name" "$dry_run" "$trigger"

    # 3) Orphan retention (age-based; runs for EVERY policy, incl. never/accumulate).
    declare -f run_orphan_retention_for_vm >/dev/null 2>&1 && \
        run_orphan_retention_for_vm "$vm_name" "$orphan_dry_run" "$trigger"

    return 0
}

#################################################################################
# ARCHIVE CHAIN REMOVAL (for --prune)
#################################################################################

# Remove a single archived chain directory from .archives/
# Args: $1 - vm_name
#       $2 - period_id
#       $3 - chain_name (e.g. chain-2026-03-09)
#       $4 - dry_run (true|false)
#       $5 - caller (prune|retention, default: prune)
# Returns: 0 on success, 1 on error
_remove_archive_chain() {
    local vm_name="$1"
    local period_id="$2"
    local chain_name="$3"
    local dry_run="${4:-false}"
    local caller="${5:-prune}"
    local trigger="${6:-prune}"
    local safe_name
    safe_name=$(vm_fs_name "$vm_name") || return $?
    local chain_dir="${BACKUP_PATH}${safe_name}/${period_id}/.archives/${chain_name}"
    
    local _v3_raw _v3_rc
    _v3_raw=$(vm_configured_policy_is_known "$vm_name"; _v3_prc=$?; printf x; exit "$_v3_prc")
    _v3_rc=$?
    _v3_raw="${_v3_raw%x}"
    if [[ $_v3_rc -ne 0 ]]; then
        log_error "retention_module.sh" "_remove_archive_chain" \
            "Refusing to remove archive chain $chain_dir for VM '$vm_name': $(_v3_refusal_phrase "$_v3_rc" "$_v3_raw")"
        log_retention_action "error" "$vm_name" "archive_chain" "$chain_dir" "$period_id" \
            "$_v3_raw" "0" "0" "0" "0" "unknown_policy" "$trigger" "false" "$caller"
        return 1
    fi

    if [[ ! -d "$chain_dir" ]]; then
        log_error "retention_module.sh" "_remove_archive_chain" \
            "Archive chain not found: $chain_dir"
        return 1
    fi
    
    local freed_bytes
    freed_bytes=$(du -sb "$chain_dir" 2>/dev/null | cut -f1 || echo 0)
    local policy=$(get_vm_rotation_policy "$vm_name")
    
    # Safety check
    if ! _is_safe_to_remove "$chain_dir"; then
        log_error "retention_module.sh" "_remove_archive_chain" \
            "Safety check failed: $chain_dir"
        return 1
    fi
    
    # FF-185: dry-run report AFTER the safety check (mirrors _remove_period) so a
    # preview never overstates a chain the real run would refuse.
    if [[ "$dry_run" == "true" ]]; then  # [DRY-RUN-KEEPER: local-param polarity preserved, see 109-phase7-spec.md §1.3.3]
        log_info "retention_module.sh" "_remove_archive_chain" \
            "[DRY RUN] Would remove archive chain: $chain_dir (${freed_bytes} bytes)"
        echo "$freed_bytes"
        return 0
    fi
    
    # Log chain event BEFORE removal — event name derived from caller
    local target_status="purged"
    [[ "$caller" == "retention" ]] && target_status="deleted"
    if declare -f sqlite_log_chain_event >/dev/null 2>&1; then
        sqlite_log_chain_event "chain_${target_status}" "$vm_name" "$chain_name" "$period_id" \
            "$chain_dir" ".archives/$chain_name" "" "$freed_bytes" "$caller"
    fi
    
    log_info "retention_module.sh" "_remove_archive_chain" \
        "Removing archive chain: $chain_dir"
    
    rm -rf "$chain_dir" || {
        log_error "retention_module.sh" "_remove_archive_chain" \
            "Failed to remove: $chain_dir"
        log_retention_action "error" "$vm_name" "archive_chain" "$chain_dir" "$period_id" \
            "$policy" "0" "0" "0" "0" "rm_failed" "$trigger" "false" "$caller"
        return 1
    }
    
    log_retention_action "delete" "$vm_name" "archive_chain" "$chain_dir" "$period_id" \
        "$policy" "0" "0" "0" "$freed_bytes" "" "$trigger" "true" "$caller"
    
    log_file_operation "delete" "$vm_name" "$chain_dir" "" \
        "directory" "${caller^} archive chain removal" "_remove_archive_chain" "true" "" "$freed_bytes"
    
    echo "$freed_bytes"
    return 0
}

# Remove all archives within a period (keep active chain)
# Args: $1 - vm_name
#       $2 - period_id
#       $3 - dry_run (true|false)
#       $4 - caller (prune|retention, default: prune)
# Returns: 0 on success, 1 on error (partial removal still returns 1)
_remove_archives_in_period() {
    local vm_name="$1"
    local period_id="$2"
    local dry_run="${3:-false}"
    local caller="${4:-prune}"
    local trigger="${5:-prune}"
    local safe_name
    safe_name=$(vm_fs_name "$vm_name") || return $?
    local archives_dir="${BACKUP_PATH}${safe_name}/${period_id}/.archives"
    
    local _v3_raw _v3_rc
    _v3_raw=$(vm_configured_policy_is_known "$vm_name"; _v3_prc=$?; printf x; exit "$_v3_prc")
    _v3_rc=$?
    _v3_raw="${_v3_raw%x}"
    if [[ $_v3_rc -ne 0 ]]; then
        log_error "retention_module.sh" "_remove_archives_in_period" \
            "Refusing to remove archives in $archives_dir for VM '$vm_name': $(_v3_refusal_phrase "$_v3_rc" "$_v3_raw")"
        log_retention_action "error" "$vm_name" "archives" "$archives_dir" "$period_id" \
            "$_v3_raw" "0" "0" "0" "0" "unknown_policy" "$trigger" "false" "$caller"
        return 1
    fi

    if [[ ! -d "$archives_dir" ]]; then
        log_debug "retention_module.sh" "_remove_archives_in_period" \
            "No archives directory: $archives_dir"
        return 0
    fi
    
    local total_freed=0
    local chain_count=0
    local fail_count=0
    local chain_dir
    
    for chain_dir in "$archives_dir"/chain-*; do
        [[ -d "$chain_dir" ]] || continue
        local chain_name
        chain_name=$(basename "$chain_dir")
        local result rc
        result=$(_remove_archive_chain "$vm_name" "$period_id" "$chain_name" "$dry_run" "$caller" "$trigger")
        rc=$?
        if [[ $rc -eq 0 ]]; then
            total_freed=$(( total_freed + ${result:-0} ))
            (( chain_count++ ))
        else
            (( fail_count++ ))
        fi
    done
    
    if [[ "$dry_run" != "true" && $chain_count -gt 0 ]]; then  # [DRY-RUN-KEEPER: local-param inverted polarity preserved, see 109-phase7-spec.md §1.3.3]
        # Remove the empty .archives directory if all chains removed
        if [[ $fail_count -eq 0 ]]; then
            rmdir "$archives_dir" 2>/dev/null
        fi
        # DUP-10: rebuild_chain_manifest call removed (writer to dead file).
    fi
    
    log_info "retention_module.sh" "_remove_archives_in_period" \
        "Archives in $vm_name/$period_id: removed=$chain_count failed=$fail_count freed=${total_freed} bytes"
    
    echo "$total_freed"
    [[ $fail_count -gt 0 ]] && return 1
    return 0
}

# Remove all data for a VM (all periods, all archives, VM directory)
# This is the nuclear option — zero backup data remains after this.
# Args: $1 - vm_name
#       $2 - dry_run (true|false)
#       $3 - caller (prune, default: prune)
# Returns: 0 on success, 1 on error (partial removal)
_remove_vm_all() {
    local vm_name="$1"
    local dry_run="${2:-false}"
    local caller="${3:-prune}"
    local trigger="${4:-prune}"
    local safe_name
    safe_name=$(vm_fs_name "$vm_name") || return $?
    local vm_dir="${BACKUP_PATH}${safe_name}"
    
    local _v3_raw _v3_rc
    _v3_raw=$(vm_configured_policy_is_known "$vm_name"; _v3_prc=$?; printf x; exit "$_v3_prc")
    _v3_rc=$?
    _v3_raw="${_v3_raw%x}"
    if [[ $_v3_rc -ne 0 ]]; then
        log_error "retention_module.sh" "_remove_vm_all" \
            "Refusing to remove all data in $vm_dir for VM '$vm_name': $(_v3_refusal_phrase "$_v3_rc" "$_v3_raw")"
        log_retention_action "error" "$vm_name" "vm_all" "$vm_dir" "" \
            "$_v3_raw" "0" "0" "0" "0" "unknown_policy" "$trigger" "false" "$caller"
        return 1
    fi

    if [[ ! -d "$vm_dir" ]]; then
        log_error "retention_module.sh" "_remove_vm_all" \
            "VM directory not found: $vm_dir"
        return 1
    fi
    
    local total_freed=0
    local period_count=0
    local fail_count=0
    
    # Iterate all period directories and remove each via _remove_period
    local period_dir
    for period_dir in "$vm_dir"/*/; do
        [[ -d "$period_dir" ]] || continue
        local period_id
        period_id=$(basename "$period_dir")
        
        # Skip non-period dirs (e.g. _state, .hidden)
        [[ "$period_id" == _* || "$period_id" == .* ]] && continue
        
        local period_bytes
        period_bytes=$(du -sb "$period_dir" 2>/dev/null | cut -f1 || echo 0)
        
        if _remove_period "$vm_name" "$period_id" "$dry_run" "true" "$caller" "$trigger"; then
            # Verify deletion actually happened (protection may skip with rc=0)
            if [[ ! -d "$period_dir" ]] || [[ "$dry_run" == "true" ]]; then  # [DRY-RUN-KEEPER: local-param polarity preserved, see 109-phase7-spec.md §1.3.3]
                total_freed=$(( total_freed + ${period_bytes:-0} ))
            fi
            (( period_count++ ))
        else
            (( fail_count++ ))
        fi
    done
    
    # Remove the VM directory itself (should be empty now)
    if [[ "$dry_run" != "true" && $fail_count -eq 0 ]]; then  # [DRY-RUN-KEEPER: local-param inverted polarity preserved, see 109-phase7-spec.md §1.3.3]
        if [[ -d "$vm_dir" ]]; then
            # Only remove if empty (safety)
            local remaining
            remaining=$(find "$vm_dir" -mindepth 1 -maxdepth 1 2>/dev/null | wc -l)
            if [[ "$remaining" -eq 0 ]]; then
                rm -rf "$vm_dir"
                log_info "retention_module.sh" "_remove_vm_all" \
                    "Removed VM directory: $vm_dir"
            else
                log_warn "retention_module.sh" "_remove_vm_all" \
                    "VM directory not empty after period removal ($remaining items remain): $vm_dir"
            fi
        fi
    fi
    
    log_info "retention_module.sh" "_remove_vm_all" \
        "VM $vm_name: periods_removed=$period_count failed=$fail_count freed=${total_freed} bytes"
    
    echo "$total_freed"
    [[ $fail_count -gt 0 ]] && return 1
    return 0
}

# Safety check before removal
# Args: $1 - path to check
# Returns: 0 if safe, 1 if not safe
_is_safe_to_remove() {
    local path="$1"
    
    # Normalize paths - remove double slashes and trailing slashes for comparison
    local norm_path="${path//\/\//\/}"
    norm_path="${norm_path%/}"
    local norm_backup="${BACKUP_PATH//\/\//\/}"
    norm_backup="${norm_backup%/}"
    
    # Must be under BACKUP_PATH
    [[ "$norm_path" != "${norm_backup}"/* ]] && return 1
    
    # Must not be BACKUP_PATH itself
    [[ "$norm_path" == "$norm_backup" ]] && return 1
    
    # Must be a directory
    [[ ! -d "$path" ]] && return 1
    
    # Path depth check (at least VM/period)
    local rel_path="${norm_path#${norm_backup}/}"
    local depth
    depth=$(echo "$rel_path" | tr '/' '\n' | wc -l)
    [[ "$depth" -lt 2 ]] && return 1
    
    return 0
}

#################################################################################
# CHAIN ARCHIVING
#################################################################################

# Archive active chains before period rotation
# Called when transitioning to a new period
# Args: $1 - vm_name
#       $2 - old_period_id
#       $3 - archive_reason (period_boundary|manual|error_recovery)
# Returns: 0 on success, 1 on error
archive_active_chains() {
    local vm_name="$1"
    local old_period_id="$2"
    local archive_reason="${3:-period_boundary}"
    local safe_name
    safe_name=$(vm_fs_name "$vm_name") || return $?
    local period_dir="${BACKUP_PATH}${safe_name}/${old_period_id}"
    
    if [[ ! -d "$period_dir" ]]; then
        log_debug "retention_module.sh" "archive_active_chains" \
            "Period directory not found: $period_dir"
        return 0
    fi
    
    # DUP-10: derive active chain id from disk (mtime of earliest .full.data
    # in the OLD period — not current period — because this function is invoked
    # at period boundary against the closing period).
    local active_chain
    local earliest_mtime
    earliest_mtime=$(find "$period_dir" -maxdepth 1 -type f \
      \( -name "*.full.data" -o -name "*.copy.data" -o -name "*.inc.virtnbdbackup.*.data" \) \
      -printf '%T@\n' 2>/dev/null | sort -n | head -1)
    if [[ -n "$earliest_mtime" ]]; then
      active_chain="chain-$(date -d "@${earliest_mtime%.*}" +%Y-%m-%d)"
    fi

    if [[ -z "$active_chain" ]]; then
        log_debug "retention_module.sh" "archive_active_chains" \
            "No active chain to archive for: $vm_name"
        return 0
    fi

    # Count restore points directly from disk (DUP-10: was count_period_restore_points)
    local restore_point_count
    restore_point_count=$(find "$period_dir" -maxdepth 1 -type f \
      \( -name "*.full.data" -o -name "*.copy.data" -o -name "*.inc.virtnbdbackup.*.data" \) \
      2>/dev/null | wc -l)
    
    if [[ "$restore_point_count" -eq 0 ]]; then
        log_debug "retention_module.sh" "archive_active_chains" \
            "No restore points in period $old_period_id for chain $active_chain"
        return 0
    fi
    
    # B4/CLEAN-01: archive via the shared canonical mover. The previous body
    # wrote to <period>/.chain-<ts> (invisible to vmrestore; later reaped as a
    # stub) and moved nothing (dead backup-<name>* pattern). Delegate to
    # _archive_chain_files so the period-boundary path produces the SAME canonical
    # .archives/chain-<date> layout (incl. NVRAM/TPM) as the in-backup archiver,
    # and honour dry-run (previously absent here).
    if is_dry_run; then
        log_info "retention_module.sh" "archive_active_chains" \
            "[DRY-RUN] Would archive chain $active_chain (period $old_period_id, $restore_point_count restore points) into .archives/"
        return 0
    fi

    if ! declare -f _archive_chain_files >/dev/null 2>&1; then
        log_error "retention_module.sh" "archive_active_chains" \
            "Shared archiver _archive_chain_files unavailable - refusing to archive (avoids mis-filing the chain)"
        return 1
    fi

    log_info "retention_module.sh" "archive_active_chains" \
        "Archiving chain: $active_chain (period: $old_period_id)"

    _archive_chain_files "$vm_name" "$period_dir"
    local _acf_rc=$?
    local archive_dir="$_ARCHIVE_LAST_PATH"
    if (( _acf_rc == 2 )); then
        log_debug "retention_module.sh" "archive_active_chains" \
            "Nothing to archive for $vm_name in period $old_period_id"
        return 0
    elif (( _acf_rc != 0 )); then
        log_error "retention_module.sh" "archive_active_chains" \
            "Failed to archive chain for $vm_name (shared mover rc=$_acf_rc)"
        return 1
    fi

    local files_moved=${_ARCHIVE_LAST_TOTAL:-0}
    local total_bytes
    total_bytes=$(du -sb "$archive_dir" 2>/dev/null | cut -f1 || echo 0)

    # Update SQLite chain_health to mark as archived (INT-20: archive_path="" keeps
    # chain_location semantics; total_bytes persists archive_size_bytes).
    if declare -f sqlite_archive_chain >/dev/null 2>&1; then
        sqlite_archive_chain "$vm_name" "$old_period_id" "$archive_dir" "" "$total_bytes"
        log_debug "retention_module.sh" "archive_active_chains" \
            "Marked chain as archived in SQLite: $vm_name/$old_period_id (size=${total_bytes}B)"
    fi

    # Log chain lifecycle. archive_subdir = basename of the canonical dest (the old
    # dangling $archive_subdir from the DUP-10 removal is gone).
    if declare -f log_chain_lifecycle >/dev/null 2>&1; then
        log_chain_lifecycle "chain_archived" "$vm_name" "$active_chain" "$old_period_id" \
            "$archive_dir" "$(basename "$archive_dir")" \
            "$files_moved" "$total_bytes" "$archive_reason" "period_rotation" \
            "incremental" "" ""
    fi

    log_info "retention_module.sh" "archive_active_chains" \
        "Archived $files_moved files (${total_bytes} bytes) to $archive_dir"

    return 0
}

#################################################################################
# FILESYSTEM ↔ DATABASE RECONCILIATION
#################################################################################

# Reconcile filesystem state with chain_health DB records for a single VM.
# Fixes two classes of mismatch:
#   1. DB says active/archived, but period directory is missing → mark 'deleted'
#   2. Filesystem has period, but DB has no row → insert minimal 'active' record
# Args: $1 - vm_name
#       $2 - dry_run (optional, default false)
# Returns: 0 on success (or no mismatches), 1 on error
reconcile_vm_chain_state() {
    local vm_name="$1"
    local dry_run="${2:-false}"
    local safe_name
    safe_name=$(vm_fs_name "$vm_name") || return $?
    local vm_dir="${BACKUP_PATH}${safe_name}"
    local db_path="${VMBACKUP_DB:-${BACKUP_PATH%/}/_state/vmbackup.db}"

    [[ ! -d "$vm_dir" ]] && return 0
    [[ ! -f "$db_path" ]] && return 0

    local fixed_phantom=0 fixed_orphan=0

    # --- Pass 1: DB rows with no matching filesystem directory → phantom records
    # Phase 4 commit 4a: typed read via lib/sqlite_ro.sh.
    local db_periods
    db_periods=$(sqlite_get_tracked_periods "$db_path" "$vm_name")

    local period_id
    while IFS= read -r period_id; do
        [[ -z "$period_id" ]] && continue
        local period_dir="${vm_dir}/${period_id}"
        if [[ ! -d "$period_dir" ]]; then
            if [[ "$dry_run" == "true" ]]; then  # [DRY-RUN-KEEPER: local-param polarity preserved, see 109-phase7-spec.md §1.3.3]
                log_info "retention_module.sh" "reconcile_vm_chain_state" \
                    "[DRY RUN] Would mark phantom record as deleted: $vm_name/$period_id"
            else
                log_warn "retention_module.sh" "reconcile_vm_chain_state" \
                    "Phantom record: $vm_name/$period_id (DB says active, filesystem missing) → marking deleted"
                # Phase 4 commit 4b: typed write via lib/sqlite_module.sh.
                sqlite_mark_phantom_chain "$vm_name" "$period_id" 2>/dev/null
            fi
            ((fixed_phantom++))
        fi
    done <<< "$db_periods"

    # --- Pass 2: Filesystem directories with no DB row → create minimal record
    local fs_periods
    # UNI-007 (Phase 3): consumes lib/period.sh::get_vm_periods. vm_dir already
    # resolved at function top.
    fs_periods=$(get_vm_periods "$vm_dir")

    while IFS= read -r period_id; do
        [[ -z "$period_id" ]] && continue
        # Phase 4 commit 4a: typed read via lib/sqlite_ro.sh.
        local exists
        exists=$(sqlite_chain_period_exists_count "$db_path" "$vm_name" "$period_id")
        if [[ "${exists:-0}" -eq 0 ]]; then
            local detected_policy=$(detect_period_policy "$period_id")
            if [[ "$dry_run" == "true" ]]; then  # [DRY-RUN-KEEPER: local-param polarity preserved, see 109-phase7-spec.md §1.3.3]
                log_info "retention_module.sh" "reconcile_vm_chain_state" \
                    "[DRY RUN] Would create DB record for untracked period: $vm_name/$period_id (policy=$detected_policy)"
            else
                log_info "retention_module.sh" "reconcile_vm_chain_state" \
                    "Untracked period: $vm_name/$period_id → creating DB record (policy=$detected_policy)"
                # Phase 4 commit 4b: typed write via lib/sqlite_module.sh.
                sqlite_register_untracked_period "$vm_name" "$period_id" "$detected_policy" 2>/dev/null
            fi
            ((fixed_orphan++))
        fi
    done <<< "$fs_periods"

    if [[ $((fixed_phantom + fixed_orphan)) -gt 0 ]]; then
        log_info "retention_module.sh" "reconcile_vm_chain_state" \
            "$vm_name: reconciled $fixed_phantom phantom(s), $fixed_orphan untracked period(s) (dry_run=$dry_run)"
    fi

    return 0
}

# Reconcile all VMs in backup path
# Args: $1 - dry_run (optional, default false)
reconcile_all_chain_state() {
    local dry_run="${1:-false}"
    local vm_dir

    log_info "retention_module.sh" "reconcile_all_chain_state" \
        "Starting filesystem ↔ DB reconciliation (dry_run=$dry_run)"

    while IFS= read -r vm_dir; do
        [[ -z "$vm_dir" ]] && continue
        # Skip non-VM directories (_state, _archive, etc.)
        local dir_name=$(basename "$vm_dir")
        [[ "$dir_name" == _* ]] && continue
        [[ "$dir_name" == .* ]] && continue

        # FF-186 (RECON-01): the on-disk basename is the vm_fs_name TOKEN
        # (slug-<sha256>) for spaced/special VM names, but the catalogue is keyed
        # on the REAL libvirt name. Resolve token -> real (the same mapper PRUNE-01
        # uses in run_prune_mode) so pass-1 phantom detection and pass-2
        # registration hit the correct key. Falls back to the basename when the
        # mapper is absent (name already safe / VM gone from libvirt).
        local real_name="$dir_name"
        declare -f _prune_real_name >/dev/null 2>&1 && real_name=$(_prune_real_name "$dir_name")

        reconcile_vm_chain_state "$real_name" "$dry_run"
    done < <(find "$BACKUP_PATH" -maxdepth 1 -mindepth 1 -type d 2>/dev/null | sort)

    log_info "retention_module.sh" "reconcile_all_chain_state" \
        "Reconciliation complete"
}

#################################################################################
# ACCUMULATE ARCHIVE RETENTION (ACCUMULATE_RETAIN_POINTS)
#
# ACCUMULATE_RETAIN_POINTS caps the restore points an accumulate VM keeps,
# counting its LIVE chain (the backup files directly in <BACKUP_PATH><vm_fs_name>)
# and every ARCHIVED chain (a real directory <vm>/.archives/chain-*) together;
# retention enforces it by removing WHOLE archived chains, oldest first by the
# catalogue's record of when each was archived. The live chain is never
# touched; neither is .archives itself nor anything in it that is not a chain.
# Unset or empty = unlimited: the pass returns before any read, log line or row
# (the shipped default, so an upgrade deletes nothing until the operator opts
# in). ACCUMULATE_HARD_LIMIT / ACCUMULATE_WARN_DEPTH are not read here: they
# still govern only the live chain's length before rotation
# (_check_accumulate_limit_pre_backup), never archived history.
#
# Restore points of a directory: get_restore_point_count's rule (vmbackup.sh)
# applied to that directory alone. Archiving order: take the catalogue's archive
# lifecycle events for a chain's path (chain_archived / chain_deleted /
# chain_purged, sqlite_get_vm_archive_lifecycle_events; paths compared with
# repeated '/' collapsed and a trailing '/' removed). The LATEST is the one with
# the highest event id: chain_events.id is AUTOINCREMENT, so ids follow
# insertion order whatever the host clock does, while session ids are the clock
# at session start and never order anything here. The chain is ESTABLISHED when
# that latest event is a chain_archived event with a decimal session_id and no
# REMOVAL LEFTOVER for its path is in .archives: the event's id is the chain's
# order key (ascending = oldest first). The latest event decides because a path
# is reused: archives take the first free chain-<date>[.N] name, so a chain
# removed on its archiving day frees that name for a later archiving.
#
# Fail-closed - each keeps EVERY archived chain of the VM for the pass: an
# invalid cap (ERROR); a restore-point count find cannot take (WARN); lifecycle
# events unreadable (one WARN); any archived chain not established (WARN plus a
# skip/order_unestablished row per such chain); a chain-* symbolic link the
# catalogue does not place (ERROR); the catalogue writer unavailable, so no
# removal could be recorded (one ERROR; nothing is moved). Walking the
# established chains oldest first while the total exceeds the cap, the first
# refusal stops the walk and no newer chain is removed in its place: safety - a
# symbolic link, a bad name or _is_safe_to_remove failing (ERROR,
# error/safety_check_failed row); last full - with no *.full.data/*.copy.data
# file in the live chain, the newest archived chain holding one is the VM's
# last full backup and is never removed (WARN, skip/last_full row); protection -
# the VM's chain_health 'accumulate' row has purge_eligible=0, or that read
# fails (skip/protected row); the removal itself failing (ERROR).
# A removal never leaves a part-deleted chain at a chain-* path: the chain is
# renamed whole to .accum-removing.<N>.<chain name> before anything is recorded
# or deleted (see _accum_remove_chain). Such an entry left behind by a failed or
# interrupted removal is a REMOVAL LEFTOVER: never counted or removed, named by
# an ERROR on every pass, and while it is there a chain at its original path is
# not established. A dry run (the dry_run argument or is_dry_run) takes the
# same walk reading only: each chain a real pass would remove is named in a
# "Would remove" line, each refusal is logged as a real pass would log it, and
# no row is written. It does not reach _accum_remove_chain's re-checks, so it
# can also name a chain whose removal a real pass then refuses there (e.g. a
# chain that is itself a mount point).
#
# PENDING POINT: accumulate_retention_preview (called from backup_vm's dry-run
# success branch, for a VM whose backup vmbackup --dry-run simulates) runs the
# pass as a dry run counting ONE more restore point in the live chain - the
# one that backup would add - and treats the live chain as holding a full, so
# no last-full floor applies. It names the chains a real post-backup pass
# would remove, except in two disclosed cases: (a) on a night a real run
# archives the live chain before its new full (the pre-backup rotation at
# ACCUMULATE_HARD_LIMIT, or another archive-before-full path), that chain is
# still the live chain in the preview, so where the real pass goes on to
# remove it too (a cap below its restore points plus one) the preview does not
# name it; (b) for a damaged live chain holding no full backup, the real pass
# applies the last-full floor, so the preview may name chains it keeps (never
# fewer).
#################################################################################

# Collapse repeated '/' and remove a trailing '/': the form in which the
# archiving-order check compares a chain's path with an event's chain_location.
_accum_norm_path() {
    local p="$1"
    while [[ "$p" == *//* ]]; do
        p="${p//\/\//\/}"
    done
    printf '%s' "${p%/}"
}

# Return 0 iff decimal digit string $1 is numerically greater than $2. Leading
# zeros are ignored. The catalogue text is compared as decimal strings (length,
# then lexically) without bash arithmetic evaluation, so a leading zero is
# never read as octal, untrusted text is never evaluated, and no length
# overflows.
_accum_dec_gt() {
    local LC_ALL=C
    local a="${1#"${1%%[!0]*}"}" b="${2#"${2%%[!0]*}"}"
    if [[ ${#a} -ne ${#b} ]]; then
        [[ ${#a} -gt ${#b} ]]
        return
    fi
    [[ "$a" > "$b" ]]
}

# Print "<points> <full>" for ONE directory. <points> follows
# get_restore_point_count's rule (vmbackup.sh): 1 if it directly holds a
# *.full.data or *.copy.data file, plus the number of distinct N (as numbers,
# like that function's sort -un) among the *.inc.virtnbdbackup.N.data files
# directly in it. <full> is 1 if it directly holds such a full/copy file, else
# 0. Unlike that function it FAILS (rc 1, nothing printed) when find cannot
# read the directory, so the pass keeps everything instead of acting on a
# wrong count.
_accum_restore_points() {
    local dir="$1" out f n key full=0 nlev
    local -A levels=()
    if ! out=$(find "$dir" -maxdepth 1 -type f \( -name '*.full.data' -o -name '*.copy.data' \) -print -quit 2>/dev/null); then
        return 1
    fi
    [[ -n "$out" ]] && full=1
    if ! out=$(find "$dir" -maxdepth 1 -type f -name '*.inc.virtnbdbackup.*.data' 2>/dev/null); then
        return 1
    fi
    while IFS= read -r f; do
        [[ "$f" =~ \.inc\.virtnbdbackup\.([0-9]*)\.data$ ]] || continue
        n="${BASH_REMATCH[1]}"
        key="${n#"${n%%[!0]*}"}"
        levels["k${key:-0}"]=1
    done <<< "$out"
    nlev=${#levels[@]}
    printf '%s %s\n' "$(( full + nlev ))" "$full"
}

# Return 0 iff <path> may be removed as an archived chain by the pass: a real
# directory (not a symbolic link) whose name is ONE path component beginning
# 'chain-', directly under <archives_dir> (itself not a symbolic link), that
# passes _is_safe_to_remove. Otherwise print why and return 1.
_accum_chain_is_removable() {
    local path="$1" arch_dir="$2"
    local name="${path##*/}"
    if [[ "$name" != chain-* || "$path" != "$arch_dir/$name" ]]; then
        printf '%s' "its name is not a single path component beginning 'chain-' directly under $arch_dir"
        return 1
    fi
    if [[ -L "$arch_dir" ]]; then
        printf '%s' "$arch_dir is a symbolic link"
        return 1
    fi
    if [[ -L "$path" ]]; then
        printf '%s' "it is a symbolic link (neither the link nor its target is touched)"
        return 1
    fi
    if [[ ! -d "$path" ]]; then
        printf '%s' "it is not a directory"
        return 1
    fi
    if ! _is_safe_to_remove "$path"; then
        printf '%s' "it fails the safety check (_is_safe_to_remove)"
        return 1
    fi
    return 0
}

# Return 0 iff a removal could be recorded: the chain_events writer is defined
# and the catalogue module is available (sqlite_log_chain_event returns 1
# without writing when SQLITE_MODULE_AVAILABLE is not 1).
_accum_writer_ok() {
    declare -f sqlite_log_chain_event >/dev/null 2>&1 \
        && [[ "${SQLITE_MODULE_AVAILABLE:-}" == "1" ]]
}

# Write one retention_events row for the pass - never under a dry run.
# Args: dry action vm target_path cap total freed_bytes preserve_reason trigger success
_accum_row() {
    [[ "$1" == "true" ]] && return 0
    declare -f log_retention_action >/dev/null 2>&1 || return 0
    log_retention_action "$2" "$3" "archive_chain" "$4" "accumulate" "accumulate" \
        "$5" "$6" "0" "$7" "$8" "$9" "${10}" "accumulate_retention"
}

# Put a chain whose removal cannot go on back at its path, whole, before any of
# its files is deleted: it stays (or becomes again) an established archived
# chain that a later pass can remove. Logs one ERROR either way.
# Args: vm_name chain_path aside_path reason
# Returns: 0 the chain is whole at its path; 1 it could not be put back (it
#          then stays at aside_path, a removal leftover for its path).
_accum_put_back() {
    local vm_name="$1" chain_path="$2" aside="$3" reason="$4"
    if [[ -d "$chain_path" && ! -L "$chain_path" && ! -e "$aside" && ! -L "$aside" ]]; then
        log_error "retention_module.sh" "_accum_put_back" \
            "Archived chain $chain_path of VM '$vm_name' $reason - it is left whole at its path and no removal is recorded; no newer archived chain is removed this pass"
        return 0
    fi
    if [[ ! -e "$chain_path" && ! -L "$chain_path" && -d "$aside" && ! -L "$aside" ]] \
        && mv -T -- "$aside" "$chain_path" \
        && [[ -d "$chain_path" && ! -L "$chain_path" && ! -e "$aside" && ! -L "$aside" ]]; then
        log_error "retention_module.sh" "_accum_put_back" \
            "Archived chain $chain_path of VM '$vm_name' $reason - it was moved back whole to its path and no removal is recorded; no newer archived chain is removed this pass"
        return 0
    fi
    log_error "retention_module.sh" "_accum_put_back" \
        "Archived chain $chain_path of VM '$vm_name' $reason, and it could not be put back whole at its path: check $chain_path and $aside by hand (a chain at $aside is not listed as an archived chain until it is renamed back)"
    return 1
}

# Remove ONE archived chain for _accumulate_retain_points_pass (real runs only).
# It carries neither a dry-run check nor a configured-policy check of its own
# (unlike _remove_period, _remove_orphan_period and _remove_archive_chain,
# which re-check both): it relies on its one caller, the pass's non-dry
# branch, reached only after the pass's policy check. A second caller must
# apply both checks itself.
# Nothing is moved unless the removal can be recorded (_accum_writer_ok). The
# chain never lies part-deleted at its chain-* path: after re-checking it, it
# is first RENAMED whole - one rename(2) inside .archives, atomic because the
# chain and its aside name share that parent directory - to
# .accum-removing.<N>.<chain name>, a name no chain-* glob lists (not this
# pass, not vmrestore). <N> is the lowest counter (0-99) that keeps the aside
# name free of any existing entry; aside names of different chains differ by
# the chain name itself. The counter comes FIRST, so the chain name reads back
# unambiguously as everything after '.accum-removing.<digits>.'. Only then is
# anything recorded or deleted:
#   1. the rename fails or cannot be verified -> the chain is (put back) whole
#      at its path, no removal is recorded (an error/move_failed row is), the
#      pass stops (a later pass retries);
#   2. the chain_events 'chain_deleted' row (chain_location = the normalised
#      ORIGINAL path, so the next pass's lifecycle read sees the removal)
#      cannot be written -> the chain is renamed back whole, no removal is
#      recorded (an error/record_failed row is), the pass stops;
#   3. deleting the renamed directory fails part-way -> the leftover is a
#      REMOVAL LEFTOVER (never counted or removed by the pass) named by an
#      ERROR here and on every later pass; the removal is recorded, so later
#      passes go on pruning the VM (a chain later archived at the same path is
#      not established while the leftover is there).
# On success writes the retention_events 'delete' and file_operations rows.
# Args: vm_name vm_dir chain_path archives_dir restore_points cap total_before trigger
# Returns: 0 removed; 1 refused or failed (the pass stops).
_accum_remove_chain() {
    local vm_name="$1" vm_dir="$2" chain_path="$3" arch_dir="$4"
    local pts="$5" cap="$6" total="$7" trigger="$8"
    local chain_name="${chain_path##*/}" why freed norm dev_c dev_a aside q mv_rc
    if ! why=$(_accum_chain_is_removable "$chain_path" "$arch_dir"); then
        log_error "retention_module.sh" "_accum_remove_chain" \
            "Refusing to remove archived chain $chain_path for VM '$vm_name': $why"
        _accum_row false "error" "$vm_name" "$chain_path" "$cap" "$total" "0" \
            "safety_check_failed" "$trigger" "false"
        return 1
    fi
    if ! _accum_writer_ok; then
        log_error "retention_module.sh" "_accum_remove_chain" \
            "Refusing to remove archived chain $chain_path for VM '$vm_name': the catalogue writer is unavailable, so its removal could not be recorded - left in place untouched"
        return 1
    fi
    # The rename below is one rename(2) and can never fall back to
    # copy-and-delete because the chain and its aside share a parent directory:
    # rename(2) cannot return EXDEV there, and a chain that is itself a mount
    # point fails with EBUSY and stays whole. This same-device check only
    # refuses, up front and with a clear message, a chain mounted from another
    # filesystem.
    dev_c=$(stat -c %d "$chain_path" 2>/dev/null)
    dev_a=$(stat -c %d "$arch_dir" 2>/dev/null)
    if [[ -z "$dev_c" || "$dev_c" != "$dev_a" ]]; then
        log_error "retention_module.sh" "_accum_remove_chain" \
            "Refusing to remove archived chain $chain_path for VM '$vm_name': it is not on the same filesystem as $arch_dir (or that cannot be checked), so it cannot leave its path in one atomic step - left whole, no removal is recorded"
        _accum_row false "error" "$vm_name" "$chain_path" "$cap" "$total" "0" \
            "safety_check_failed" "$trigger" "false"
        return 1
    fi
    q=0
    aside="$arch_dir/.accum-removing.$q.$chain_name"
    while [[ -e "$aside" || -L "$aside" ]]; do
        q=$(( q + 1 ))
        if [[ $q -gt 99 ]]; then
            log_error "retention_module.sh" "_accum_remove_chain" \
                "Refusing to remove archived chain $chain_path for VM '$vm_name': no free .accum-removing.<N>.$chain_name name in $arch_dir - left whole, no removal is recorded"
            _accum_row false "error" "$vm_name" "$chain_path" "$cap" "$total" "0" \
                "move_failed" "$trigger" "false"
            return 1
        fi
        aside="$arch_dir/.accum-removing.$q.$chain_name"
    done
    freed=$(du -sb "$chain_path" 2>/dev/null | cut -f1)
    [[ "$freed" =~ ^[0-9]+$ ]] || freed=0

    # 1. The chain leaves its path whole (-T: never into an existing directory).
    mv -T -- "$chain_path" "$aside"
    mv_rc=$?
    if [[ $mv_rc -ne 0 || -e "$chain_path" || -L "$chain_path" || -L "$aside" || ! -d "$aside" ]]; then
        _accum_put_back "$vm_name" "$chain_path" "$aside" "could not be moved off its path (mv rc $mv_rc)"
        _accum_row false "error" "$vm_name" "$chain_path" "$cap" "$total" "0" \
            "move_failed" "$trigger" "false"
        return 1
    fi
    # 2. Record the removal under the chain's original path.
    norm=$(_accum_norm_path "$chain_path")
    if ! declare -f sqlite_log_chain_event >/dev/null 2>&1 \
        || ! sqlite_log_chain_event "chain_deleted" "$vm_name" "$chain_name" "accumulate" \
            "$vm_dir" "$norm" "$pts" "$freed" "accumulate_retention" "$trigger"; then
        _accum_put_back "$vm_name" "$chain_path" "$aside" "could not have its removal recorded in the catalogue (chain_events)"
        _accum_row false "error" "$vm_name" "$chain_path" "$cap" "$total" "0" \
            "record_failed" "$trigger" "false"
        return 1
    fi
    # 3. Delete it.
    log_info "retention_module.sh" "_accum_remove_chain" \
        "Removing archived chain: $chain_path (moved aside to $aside; $pts restore point(s), $freed bytes; total $total -> $(( total - pts )), ACCUMULATE_RETAIN_POINTS=$cap)"
    if ! rm -rf -- "$aside" || [[ -e "$aside" || -L "$aside" ]]; then
        log_error "retention_module.sh" "_accum_remove_chain" \
            "Deleting archived chain $chain_path failed part-way: the leftover $aside is not an archived chain (never counted or removed by this pass) - remove it by hand; the removal is recorded and later passes go on pruning VM '$vm_name'"
        _accum_row false "error" "$vm_name" "$chain_path" "$cap" "$total" "0" \
            "rm_failed" "$trigger" "false"
        return 1
    fi
    _accum_row false "delete" "$vm_name" "$chain_path" "$cap" "$total" "$freed" \
        "" "$trigger" "true"
    if declare -f log_file_operation >/dev/null 2>&1; then
        log_file_operation "delete" "$vm_name" "$chain_path" "" "directory" \
            "Accumulate retention (ACCUMULATE_RETAIN_POINTS=$cap)" \
            "_accum_remove_chain" "true" "" "$freed"
    fi
    return 0
}

# Enforce ACCUMULATE_RETAIN_POINTS for ONE VM. Called from run_retention_for_vm's
# accumulate branch, after its unknown-policy refusal, so it runs after a
# successful backup (post_backup_hook) and for a VM the run skips
# (run_retention_for_unbacked_vm), once per retention pass; and, as a dry run
# with one pending point, by accumulate_retention_preview.
# Args: $1 vm_name  $2 dry_run (true|false)  $3 trigger
#       $4 pending (optional, default 0): restore points a simulated backup
#          would add to the live chain - honoured only in a dry run; the live
#          chain then counts as holding a full backup
# Returns: 0 done - possibly stopped at a refusal, or kept every chain because
#          an archived chain is unestablished or a chain-* symbolic link is
#          unplaced; 1 any other fail-closed abort (an invalid cap, BACKUP_PATH
#          not absolute or the VM's folder unresolvable, .archives a symbolic
#          link, a restore-point count or the lifecycle events unreadable, the
#          catalogue writer unavailable). The caller ignores it: the rest of
#          the retention pass proceeds as before.
_accumulate_retain_points_pass() {
    local vm_name="$1" dry_run="${2:-false}" trigger="${3:-post_backup}" pending="${4:-0}"
    local cap="${ACCUMULATE_RETAIN_POINTS:-}"

    # Unset or empty = unlimited: nothing is read, logged or written.
    [[ -z "$cap" ]] && return 0

    # Only a VM whose CONFIGURED policy is exactly accumulate (a known value, so
    # also its effective policy). An unrecognised policy resolves to accumulate
    # as the safe default; run_retention_for_vm refuses it before this point,
    # and it is left alone here too. LOG_FILE is emptied for this one call so
    # the predicate's own debug trace for an unrecognised value stays out of the
    # log: the pass says nothing at all for a VM it does not handle (the
    # preview is called for every VM a dry run backs up). _stranded_accum_pass
    # copies this silent capture; change the two together.
    local _v3_raw _v3_rc
    _v3_raw=$(LOG_FILE='' vm_configured_policy_is_known "$vm_name" 2>/dev/null; _v3_prc=$?; printf x; exit "$_v3_prc")
    _v3_rc=$?
    _v3_raw="${_v3_raw%x}"
    if [[ $_v3_rc -ne 0 || "$_v3_raw" != "accumulate" ]]; then
        return 0
    fi

    # 0 is INVALID, not "keep nothing": elsewhere 0 means unlimited (e.g.
    # DEST_N_BWLIMIT). A leading zero would be octal to bash arithmetic.
    if [[ ! "$cap" =~ ^[1-9][0-9]*$ ]]; then
        log_error "retention_module.sh" "_accumulate_retain_points_pass" \
            "Invalid ACCUMULATE_RETAIN_POINTS='$cap' (want a whole number of at least 1 without sign, spaces or leading zeros; unset or empty = unlimited) - no archived chain of VM '$vm_name' removed (fail-closed)"
        return 1
    fi
    # More than 18 digits is past bash arithmetic and past any reachable total:
    # never exceeded, and never used in arithmetic below.
    local cap_huge=false
    [[ ${#cap} -gt 18 ]] && cap_huge=true

    local dry=false pfx=""
    if [[ "$dry_run" == "true" ]]; then  # [DRY-RUN-KEEPER: local-param polarity preserved, see 109-phase7-spec.md §1.3.3]
        dry=true
    elif ! declare -F is_dry_run >/dev/null 2>&1 || is_dry_run; then
        dry=true    # without the predicate a dry run cannot be ruled out: read only
    fi
    [[ "$dry" == "true" ]] && pfx="[DRY RUN] "
    # A pending point exists only in a dry run simulating a backup.
    [[ "$pending" =~ ^[0-9]$ ]] || pending=0
    [[ "$dry" == "true" ]] || pending=0

    # Folder resolution: an absolute BACKUP_PATH, and a vm_fs_name result that
    # is neither empty, '.', '..' nor holds '/'. _stranded_accum_pass copies
    # these two checks; change the two together.
    if [[ "${BACKUP_PATH:-}" != /* ]]; then
        log_error "retention_module.sh" "_accumulate_retain_points_pass" \
            "BACKUP_PATH '${BACKUP_PATH:-}' is not an absolute path - no archived chain of VM '$vm_name' removed (fail-closed)"
        return 1
    fi
    local safe_name
    if ! safe_name=$(vm_fs_name "$vm_name") \
        || [[ -z "$safe_name" || "$safe_name" == "." || "$safe_name" == ".." || "$safe_name" == */* ]]; then
        log_error "retention_module.sh" "_accumulate_retain_points_pass" \
            "Cannot resolve the backup folder of VM '$vm_name' - no archived chain removed (fail-closed)"
        return 1
    fi
    local vm_dir="${BACKUP_PATH}${safe_name}"
    local arch_dir="${vm_dir}/.archives"
    if [[ -L "$arch_dir" ]]; then
        log_error "retention_module.sh" "_accumulate_retain_points_pass" \
            "${pfx}$arch_dir is a symbolic link - no archived chain of VM '$vm_name' removed (fail-closed)"
        return 1
    fi
    [[ -d "$arch_dir" ]] || return 0

    # REMOVAL LEFTOVERS (.accum-removing.<N>.<chain name>, _accum_remove_chain):
    # not archived chains - never counted, listed or removed here - but named on
    # every pass until cleared by hand; each keeps the chain now at its
    # original path unestablished.
    local lo lo_name
    local -a lo_chain=()
    for lo in "$arch_dir"/.accum-removing.*; do
        [[ -e "$lo" || -L "$lo" ]] || continue
        lo_name="${lo##*/}"
        if [[ "$lo_name" =~ ^\.accum-removing\.[0-9]+\.(.+)$ ]]; then
            lo_chain+=("${BASH_REMATCH[1]}")
        fi
        log_error "retention_module.sh" "_accumulate_retain_points_pass" \
            "${pfx}$lo is the leftover of an archived-chain removal of VM '$vm_name' that failed or was interrupted: it is not an archived chain (never counted, listed or removed by this pass) - check it and remove it by hand, or rename it back to its chain-* name if it is a complete chain whose removal was never recorded"
    done

    # Entries directly under .archives named chain-*: a real directory is an
    # archived chain (counted); a symbolic link is not (never counted or
    # removed) but is kept in view so the walk can stop at it; anything else is
    # not a chain and is ignored.
    local -a c_path=() c_link=() c_pts=() c_full=() c_key=()
    local e rp pts hf n=0 nreal=0 archived=0 live live_full total
    for e in "$arch_dir"/chain-*; do
        if [[ -L "$e" ]]; then
            c_path[n]="$e"; c_link[n]=true; c_pts[n]=0; c_full[n]=0
        elif [[ -d "$e" ]]; then
            if ! rp=$(_accum_restore_points "$e"); then
                log_warn "retention_module.sh" "_accumulate_retain_points_pass" \
                    "${pfx}Cannot count the restore points of $e - no archived chain of VM '$vm_name' removed (fail-closed)"
                return 1
            fi
            read -r pts hf <<< "$rp"
            c_path[n]="$e"; c_link[n]=false; c_pts[n]="$pts"; c_full[n]="$hf"
            archived=$(( archived + pts ))
            nreal=$(( nreal + 1 ))
        else
            continue
        fi
        n=$(( n + 1 ))
    done
    [[ $nreal -eq 0 ]] && return 0
    if ! rp=$(_accum_restore_points "$vm_dir"); then
        log_warn "retention_module.sh" "_accumulate_retain_points_pass" \
            "${pfx}Cannot count the live chain's restore points in $vm_dir - no archived chain of VM '$vm_name' removed (fail-closed)"
        return 1
    fi
    read -r live live_full <<< "$rp"
    # PENDING POINT: the restore point a simulated backup would add; the live
    # chain is then taken to hold a full backup (the preview's assumption - the
    # section banner gives the two cases where a real run differs).
    local pnote=""
    if [[ $pending -gt 0 ]]; then
        live=$(( live + pending ))
        live_full=1
        pnote=", counting $pending restore point(s) the simulated backup would add"
    fi
    total=$(( live + archived ))

    # One read of the VM's archive lifecycle events.
    local db_path="${VMBACKUP_DB:-${BACKUP_PATH%/}/_state/vmbackup.db}"
    local events ev_rc
    events=$(sqlite_get_vm_archive_lifecycle_events "$db_path" "$vm_name")
    ev_rc=$?
    if [[ $ev_rc -ne 0 ]]; then
        log_warn "retention_module.sh" "_accumulate_retain_points_pass" \
            "${pfx}Cannot read the catalogue's archive events for VM '$vm_name' ($db_path, rc $ev_rc): the archiving order of its chains is not established - no archived chain removed (fail-closed)"
        return 1
    fi
    # <id>|<session_id>|<event_type>|<chain_location>, the location LAST (it may
    # itself hold '|'); a line without three separators carries no location.
    # The reader's print order is presentation only and is not relied on.
    local -a ev_id=() ev_sess=() ev_type=() ev_loc=()
    local line rest m=0
    while IFS= read -r line; do
        [[ "$line" == *'|'*'|'*'|'* ]] || continue
        ev_id[m]="${line%%|*}"; rest="${line#*|}"
        ev_sess[m]="${rest%%|*}"; rest="${rest#*|}"
        ev_type[m]="${rest%%|*}"
        ev_loc[m]=$(_accum_norm_path "${rest#*|}")
        m=$(( m + 1 ))
    done <<< "$events"

    # Establish each entry by the LATEST event at its path (the highest id) and
    # the absence of a removal leftover for its path. An id that cannot be read
    # as a decimal leaves the latest unknown (kept).
    local i j k np nm ok x id_best s_best t_best why_un nun=0 nbar=0
    for (( i = 0; i < n; i++ )); do
        np=$(_accum_norm_path "${c_path[i]}")
        nm="${c_path[i]##*/}"
        k=0; ok=true; id_best=""; s_best=""; t_best=""
        for (( j = 0; j < m; j++ )); do
            [[ "${ev_loc[j]}" == "$np" ]] || continue
            k=$(( k + 1 ))
            if [[ ! "${ev_id[j]}" =~ ^[0-9]+$ ]]; then
                ok=false
            elif [[ -z "$id_best" ]] || _accum_dec_gt "${ev_id[j]}" "$id_best"; then
                id_best="${ev_id[j]}"; s_best="${ev_sess[j]}"; t_best="${ev_type[j]}"
            fi
        done
        why_un=""
        for x in "${lo_chain[@]}"; do
            if [[ "$x" == "$nm" ]]; then
                why_un="a removal leftover for its path is still in $arch_dir"
            fi
        done
        if [[ -z "$why_un" ]]; then
            if [[ $k -eq 0 ]]; then
                why_un="no archive lifecycle event names its path"
            elif [[ "$ok" != "true" ]]; then
                why_un="an event id at its path cannot be read"
            elif [[ "$t_best" != "chain_archived" ]]; then
                why_un="its latest event is '$t_best', not an archiving"
            elif [[ ! "$s_best" =~ ^[0-9]+$ ]]; then
                why_un="its latest archive event has no decimal session id"
            fi
        fi
        c_key[i]=""
        if [[ -z "$why_un" ]]; then
            c_key[i]="$id_best"
        elif [[ "${c_link[i]}" == "true" ]]; then
            nbar=$(( nbar + 1 ))
        else
            nun=$(( nun + 1 ))
            log_warn "retention_module.sh" "_accumulate_retain_points_pass" \
                "${pfx}Archived chain ${c_path[i]} of VM '$vm_name' is KEPT: the catalogue does not establish when it was archived ($why_un) - no archived chain of VM '$vm_name' is removed while it stays unestablished"
            _accum_row "$dry" "skip" "$vm_name" "${c_path[i]}" "$cap" "$total" "0" \
                "order_unestablished" "$trigger" "true"
        fi
        if [[ "${c_link[i]}" == "true" ]]; then
            if [[ -n "${c_key[i]}" ]]; then
                log_error "retention_module.sh" "_accumulate_retain_points_pass" \
                    "${pfx}${c_path[i]} is a symbolic link, not an archived chain of VM '$vm_name': it is never counted or removed (neither it nor its target is touched), and removal stops at its place in the archiving order"
            else
                log_error "retention_module.sh" "_accumulate_retain_points_pass" \
                    "${pfx}${c_path[i]} is a symbolic link, not an archived chain of VM '$vm_name': it is never counted or removed (neither it nor its target is touched), and as the catalogue does not place it in the archiving order no archived chain of VM '$vm_name' is removed while it is there"
            fi
        fi
    done
    [[ $nun -gt 0 ]] && return 0

    if [[ "$cap_huge" == "true" ]] || (( total <= cap )); then
        log_debug "retention_module.sh" "_accumulate_retain_points_pass" \
            "$vm_name: $total restore point(s) (live $live + archived $archived$pnote) within ACCUMULATE_RETAIN_POINTS=$cap"
        return 0
    fi
    [[ $nbar -gt 0 ]] && return 0
    log_info "retention_module.sh" "_accumulate_retain_points_pass" \
        "${pfx}$vm_name holds $total restore point(s) (live $live + archived $archived$pnote) > ACCUMULATE_RETAIN_POINTS=$cap - removing archived chains oldest first"

    # Recordability, once per pass and before anything is moved.
    if ! _accum_writer_ok; then
        log_error "retention_module.sh" "_accumulate_retain_points_pass" \
            "${pfx}The catalogue writer is unavailable (sqlite_log_chain_event not defined, or SQLITE_MODULE_AVAILABLE is not 1), so no removal could be recorded - every archived chain of VM '$vm_name' is left in place untouched"
        return 1
    fi

    # Last-full floor: with no *.full.data/*.copy.data file in the live chain,
    # the newest archived chain (highest order key) that holds one is the VM's
    # last full backup and is never removed.
    local floor_idx=""
    if [[ "$live_full" != "1" ]]; then
        for (( i = 0; i < n; i++ )); do
            [[ "${c_link[i]}" == "false" && "${c_full[i]}" == "1" ]] || continue
            if [[ -z "$floor_idx" ]] || _accum_dec_gt "${c_key[i]}" "${c_key[floor_idx]}"; then
                floor_idx="$i"
            fi
        done
    fi

    # Oldest first: ascending order key (the latest archive event's id).
    local srow sortin="" idx
    local -a order=()
    for (( i = 0; i < n; i++ )); do
        printf -v srow '%s\t%s\n' "${c_key[i]}" "$i"
        sortin+="$srow"
    done
    mapfile -t order < <(printf '%s' "$sortin" | LC_ALL=C sort -t $'\t' -k1,1n | cut -f2)

    local prot_read=false removed=0 total0="$total" stop=""
    local p why pc pc_rc
    for idx in "${order[@]}"; do
        (( total > cap )) || break
        p="${c_path[idx]}"
        pts="${c_pts[idx]}"
        # Safety: a symbolic link, a bad name or _is_safe_to_remove failing.
        if ! why=$(_accum_chain_is_removable "$p" "$arch_dir"); then
            log_error "retention_module.sh" "_accumulate_retain_points_pass" \
                "${pfx}Refusing to remove archived chain $p for VM '$vm_name': $why - no newer archived chain is removed this pass"
            _accum_row "$dry" "error" "$vm_name" "$p" "$cap" "$total" "0" \
                "safety_check_failed" "$trigger" "false"
            stop="safety check"
            break
        fi
        # Last full: never remove the VM's last full backup.
        if [[ -n "$floor_idx" && "$idx" == "$floor_idx" ]]; then
            log_warn "retention_module.sh" "_accumulate_retain_points_pass" \
                "${pfx}Keeping archived chain $p: it holds the last full backup of VM '$vm_name' (the live chain holds no *.full.data or *.copy.data file) - it and every newer archived chain are kept this pass"
            _accum_row "$dry" "skip" "$vm_name" "$p" "$cap" "$total" "0" \
                "last_full" "$trigger" "true"
            stop="last-full floor"
            break
        fi
        # Protection, read once: the VM's 'accumulate' chain_health row with
        # purge_eligible=0 - or a failed read - keeps every archived chain.
        # _stranded_accum_pass (its guard (a)) reads it the same way; change
        # the two together.
        if [[ "$prot_read" == "false" ]]; then
            prot_read=true
            pc=$(sqlite_get_protected_chain_count "$db_path" "$vm_name" "accumulate")
            pc_rc=$?
            if [[ $pc_rc -ne 0 || ! "$pc" =~ ^[0-9]+$ ]]; then
                log_warn "retention_module.sh" "_accumulate_retain_points_pass" \
                    "${pfx}Cannot read the protection state of VM '$vm_name' (rc $pc_rc) - treated as protected: archived chain $p and every newer one kept (fail-closed)"
                _accum_row "$dry" "skip" "$vm_name" "$p" "$cap" "$total" "0" \
                    "protected" "$trigger" "true"
                stop="protection unreadable"
                break
            fi
            if [[ ! "$pc" =~ ^0+$ ]]; then
                log_info "retention_module.sh" "_accumulate_retain_points_pass" \
                    "${pfx}Skipping archived chain $p: VM '$vm_name' is protected (purge_eligible=0) - no archived chain removed"
                _accum_row "$dry" "skip" "$vm_name" "$p" "$cap" "$total" "0" \
                    "protected" "$trigger" "true"
                stop="protected"
                break
            fi
        fi
        if [[ "$dry" == "true" ]]; then
            log_info "retention_module.sh" "_accumulate_retain_points_pass" \
                "[DRY RUN] Would remove archived chain: $p ($pts restore point(s); total $total -> $(( total - pts )), ACCUMULATE_RETAIN_POINTS=$cap)"
        elif ! _accum_remove_chain "$vm_name" "$vm_dir" "$p" "$arch_dir" "$pts" "$cap" "$total" "$trigger"; then
            stop="removal refused or failed"
            break
        fi
        total=$(( total - pts ))
        removed=$(( removed + 1 ))
    done

    local verb="removed"
    [[ "$dry" == "true" ]] && verb="selected for removal (dry run: none removed)"
    log_info "retention_module.sh" "_accumulate_retain_points_pass" \
        "${pfx}Accumulate archive retention for VM '$vm_name': $removed archived chain(s) $verb; restore points $total0 -> $total (ACCUMULATE_RETAIN_POINTS=$cap)${stop:+; stopped at a refusal: $stop}"
    if [[ "$stop" == "last-full floor" ]]; then
        log_info "retention_module.sh" "_accumulate_retain_points_pass" \
            "${pfx}VM '$vm_name': removal stopped at its last full backup ${c_path[floor_idx]} - total $total stays above ACCUMULATE_RETAIN_POINTS=$cap"
    elif [[ -z "$stop" ]] && (( total > cap )); then
        log_info "retention_module.sh" "_accumulate_retain_points_pass" \
            "${pfx}VM '$vm_name': its live chain alone holds $live restore point(s) > ACCUMULATE_RETAIN_POINTS=$cap - the live chain is never pruned"
    fi
    return 0
}

# Preview of the ACCUMULATE_RETAIN_POINTS pass for a VM whose backup a dry run
# simulates (vmbackup --dry-run, backup_vm's dry-run success branch). Runs the
# pass read-only - it forces the dry run itself, whatever is_dry_run says - for
# the folder as it stands plus the ONE restore point the simulated backup would
# add to the live chain, which then counts as holding a full (so no last-full
# floor applies). The chains it names with "Would remove" are those a real
# pass would remove after a successful backup that added that point, except in
# the two cases the section banner discloses (a night that archives the live
# chain before its new full; a damaged live chain without a full backup). It
# writes nothing, removes nothing, and is silent for a VM whose configured
# policy is not exactly accumulate or with the cap unset or empty.
# Args: $1 vm_name
# Returns: 0 always.
accumulate_retention_preview() {
    _accumulate_retain_points_pass "${1:-}" "true" "post_backup" "1"
    return 0
}

#################################################################################
# STRANDED ACCUMULATE CHAIN (Tier 2; copilot/146 F1)
#
# A VM whose rotation policy is changed from accumulate to daily, weekly,
# monthly or never strands its FLAT CHAIN (the backup files directly in its VM
# folder) and its VM-root .archives. Nothing ever looks at them again:
#  - the change moves nothing out of the VM root. Under a periodic policy
#    backup_vm archives into the new, empty period folder; under never the VM
#    is excluded and not backed up at all;
#  - get_vm_periods lists directories only;
#  - run_retention_for_vm and pre_backup_hook take their accumulate branches
#    only while accumulate is the CURRENT policy.
# _stranded_accum_pass reclaims them once the flip that stranded them is
# RETENTION_ORPHAN_MAX_AGE_DAYS old, the same way stranded period folders are.
# run_orphan_retention_for_vm runs it for every policy: after a successful
# backup, and through run_retention_for_unbacked_vm for a VM the run does not
# back up (that is how a never VM, which is excluded, reaches it). It never
# runs for trigger orphan_dir (145/R1: a backup directory whose VM is no
# longer in libvirt, reclaimed by run_stranded_dir_reclaim). That reclaim
# removes a flat chain and a VM-root .archives it finds there itself, with
# everything else vmbackup wrote at the directory's top level and by its
# grace period alone (_sd_reclaim_own, 155), not through this pass.
#
# WHICH VM (a CANDIDATE): its CONFIGURED policy (vm_configured_policy_is_known)
# is recognised and is exactly daily, weekly, monthly or never, AND its VM
# folder holds a *.data file (the LIVE-CHAIN TEST, _stranded_live_chain_test)
# or a .archives entry of any type.
#  - never counts whether it comes from a VM_POLICY entry, the instance default
#    (BACKUP_ROTATION_POLICY) or an EXCLUDE_PATTERNS match. Operator decision
#    of 2026-09-28: "From accumulate to never would age out the VM".
#  - The VM folder must be a real directory, not a symbolic link.
#  - A VM with a qualifying policy whose folder cannot be resolved (BACKUP_PATH
#    not absolute, or vm_fs_name failing) gets one ERROR and nothing is removed.
# Every other VM is left alone without a word: nothing removed, written or
# logged, whatever the settings below hold. That covers accumulate, an
# unrecognised or unvalidated value, no folder, and a folder that is a
# symbolic link. A live accumulate VM is therefore never touched here,
# whatever the catalogue records.
#
# ORDER: for a CANDIDATE the pass decides in these steps. The first step that
# keeps everything decides alone: its report, if it makes one, is the VM's
# only report of the pass.
#  1. The LIVE-CHAIN TEST. One that cannot run keeps everything and is a
#     safety refusal (ERROR and an error/safety_check_failed row), before
#     anything else is read.
#  2. The settings RETENTION_ORPHAN_MAX_AGE_DAYS and
#     RETENTION_ORPHAN_MIN_AGE_DAYS. Each must be a string of decimal digits,
#     read in base 10 (a leading zero is not octal: '010' is ten), and the
#     minimum must be below the maximum; otherwise one ERROR.
#     run_orphan_retention_for_vm's own check reads a leading zero as octal
#     and so lets pairs such as MIN 010 / MAX 9 or MIN 09 / MAX 8 through:
#     the pass checks the pair itself.
#  3. The flip (AGE, below). Not established: a WARN and a
#     skip/flip_unestablished row.
#  4. The age. AGE below RETENTION_ORPHAN_MAX_AGE_DAYS keeps everything, with
#     nothing logged at WARN or ERROR.
#  5. The removal guards (REMOVAL GUARDS, below), in order.
#  6. The removal (REMOVAL, below) or, in a dry run, its preview (DRY RUN).
#
# AGE comes from the catalogue only (sqlite_get_vm_accumulate_flip,
# lib/sqlite_ro.sh). Two records of the same change, written by different
# paths, must agree on it: the policy_change record in config_events
# (primary) and the vm_backups row the change is dated from
# (corroboration). Operator decision (copilot/146 brief): "If the sources
# disagree, or either is missing, the outcome is KEEP and REPORT - never
# delete." The change is dated by the first successful backup after it,
# whatever runs came before that one, or, with none, by the first run of the
# VM's latest stretch on never (copilot/152):
#   A = the VM's latest vm_backups row under accumulate (any status);
#   C = the VM's first vm_backups row after A (any status): the row where the
#       recorded policy changes from accumulate;
#   B = the VM's first vm_backups row after A with status 'success' (looked
#       for only when C's policy is daily, weekly, monthly or never);
#   N = with no B, the VM's first 'excluded' never row after A that no row
#       under daily, weekly or monthly follows: the first run of its latest
#       stretch on never (looked for under the same condition as B);
#   K = the row the change is dated from: B, else N, else C;
#   R = the first policy_change of rotation_policy from accumulate to K's
#       policy that is recorded in K's session: the same change, recorded by
#       the other path in the same run. There is none when K is C (no B and
#       no N: no run before the first successful backup dates the change),
#       nor when K is a B other than C whose policy is not daily, weekly or
#       monthly, nor when K is N and the RUNNING SESSION holds a
#       policy_change from accumulate to daily, weekly or monthly recorded
#       after R - a move back from never made by this run. The RUNNING
#       SESSION is the catalogue session this run writes its own rows to;
#       there is none under a global dry run, in the preview, when the run's
#       session did not start, or when is_dry_run is not defined;
#   T = R's timestamp (UTC); AGE = whole days since T.
# The flip is ESTABLISHED only when all of these hold:
#  - the catalogue file is there and is read;
#  - A, K and R exist, and K's policy is daily, weekly, monthly or never;
#  - no later policy_change sets the rotation policy back to accumulate;
#  - A's created_at and T read as UTC times, A's created_at is not after T,
#    and T is not in the future;
#  - no vm_backups row of the VM belongs to another config instance: a row
#    whose session is recorded in sessions under an instance other than the
#    running one, "${CONFIG_INSTANCE:-default}". A row with no sessions row
#    counts as the running instance's, as sqlite_get_last_run_rotation_policy
#    reads it.
# That last condition is for config instances that share one BACKUP_PATH, and
# so one catalogue (the manual advises against it). There, another instance's
# rows can make A, K and R agree on a change this instance never made (144's
# recorder takes previous_value from the last successful backup in the whole
# catalogue), and the pass cannot see that instance's configured policy. So a
# VM another instance has backed up is never established. A, K and R are not
# scoped to this instance instead: an instance that changed long ago would
# then reclaim a chain another instance still uses.
# Otherwise everything is KEPT and reported: a WARN naming the condition that
# failed, and a skip/flip_unestablished row. That includes:
#  - every pass before the VM's first successful backup after A, unless N
#    dates the change. Runs that skipped the VM (offline-unchanged, or its
#    lock held) or failed it - one that recorded the change and then failed
#    its backup included - wrote rows after A, but K is then C, with no R.
#  - the night of that first successful backup. On that success path the
#    run's own vm_backups row (B) is written after its retention, so there
#    is no B yet: with no earlier row after A there is no C either, and after
#    skipped or failed runs K is C, with no R. The flip is established from
#    the next pass on, by R in B's session.
#  - a VM moved back from never before its first successful backup after A:
#    a row under daily, weekly or monthly after its never rows leaves no N,
#    and on the night of that backup the RUNNING SESSION's record of the
#    move back withholds R from N. From the next pass on, B dates it.
#  - a change to never made while vmbackup did not yet record changes to
#    never (before copilot/144): N has no R.
#  - a VM another config instance has also backed up into this catalogue.
# Shapes that DO establish it:
#  - the first successful backup after A, from the next pass on, whatever
#    rows come before it, provided C records daily, weekly, monthly or never:
#    R in its session. T is that record's time, not the time of an earlier
#    run that recorded the change and then failed its backup.
#  - a change to never, the night it is made, and for as long as the VM
#    stays never with no successful backup after A: the run writes its
#    'excluded' row (N) first, then the policy_change record (R). A VM moved
#    on to never after skipped or failed runs, or back on never after a move
#    back, is dated by the first run of its latest stretch on never.
# calculate_orphan_age, period ages and file times are never used as the age:
# calculate_orphan_age ages a period folder, from its last recorded successful
# backup or else the date in its name, and neither is the time of the change.
#
# THE RECLAIM SET: the VM-root .archives, whole, and the FLAT CHAIN
# (_stranded_list_flat_other). The FLAT CHAIN is:
#  - regular files directly in the VM folder named *.data (the LIVE-CHAIN
#    TEST) or with one of the other chain-artefact names that
#    _archive_chain_files (vmbackup.sh) moves;
#  - the real directories checkpoints, tpm-state and config.
# Nothing else is removed: period folders, .full-backup-month, .agent-status,
# .tpm-backup-marker, backup logs, *.partial and every other entry stay.
#
# REMOVAL GUARDS (step 5, AGE at or above RETENTION_ORPHAN_MAX_AGE_DAYS). The
# first of these refusals that applies keeps everything:
#  (a) protection: the VM's 'accumulate' chain_health row has
#      purge_eligible=0 (INFO), or cannot be read (WARN);
#  (b) no newer backup - the keep-last analogue, and ONLY for a VM now daily,
#      weekly or monthly: no successful backup after A, or no period folder
#      (WARN). A VM now never sheds everything, the last copy included
#      (operator decisions of 2026-09-22 and 2026-09-28), so (b) does not hold
#      it;
#  (c) safety (ERROR): .archives is a symbolic link, not a directory, or fails
#      _is_safe_to_remove; a symbolic link anywhere in the set; a listing of
#      the set, or the du measuring an entry, fails;
#  (d) an entry other than a directory was modified after T, or its time
#      cannot be read (WARN; the file time is a veto only, never an age);
#  (e) recordability (ERROR, no row): the catalogue writer is unavailable
#      (_accum_writer_ok, the test the accumulate cap applies), so no removal
#      could be recorded.
# REMOVAL (step 6) runs in this order: the flat chain's entries other than its
# *.data files, then .archives whole, then the *.data files last. A removal
# that fails or is interrupted part-way leaves a *.data file or .archives in
# place, so the VM stays a CANDIDATE and the next pass takes it up again.
#
# RECORDS: each pass records what it removed itself, before it returns, even
# when a later step fails:
#  - one delete row per target (.archives; the part of the flat chain it
#    removed), with its size measured before removal;
#  - a file_operations row of that size;
#  - a chain_deleted event for each archived chain it removed whole;
#  - once nothing of the set is left, whichever pass removed the rest, the
#    VM's 'accumulate' chain_health row marked deleted.
# A failed removal adds an error/rm_failed row and makes the pass (and
# run_orphan_retention_for_vm) return non-zero.
#
# DRY RUN: the pass is a dry run when its dry_run argument is 'true', when
# RETENTION_ORPHAN_DRY_RUN is 'true', when is_dry_run succeeds, or when
# is_dry_run is not defined (a dry run cannot then be ruled out).
# RETENTION_ORPHAN_DRY_RUN counts whatever dry_run argument the pass is given,
# so it holds on every path, including a VM the run skips or excludes, whose
# path (run_retention_for_unbacked_vm) also passes true under it. (The
# period-orphan handling in run_orphan_retention_for_vm follows its own
# dry_run argument, whose default is the setting.) A dry run makes the same
# reads and decisions, except under the global dry run (or with is_dry_run
# not defined) and in stranded_accumulate_preview: there is no RUNNING
# SESSION, and a global dry run writes none of the rows a real run writes
# before its retention (its exclusion and change to never, its skip row, its
# record of a move back from never). Where those decide, the judgement can
# differ, never about what is removed: the night a VM goes on to never with
# no successful backup after A, the dry run reports the change unestablished
# where the real run keeps the chain, 0 days old, unreported; the first
# night a VM moved back from never before such a backup is skipped or backed
# up, the dry run dates the change by N (where N has its R) and keeps the
# chain (unreported below RETENTION_ORPHAN_MAX_AGE_DAYS, by a removal guard
# at or above it) where the real run reports it unestablished. Each target a
# real pass would remove is named in a "[DRY RUN] Would remove" line and
# recorded as a delete/dry_run row (through log_retention_action, which
# writes nothing under the global dry run).
# Nothing is removed, and no chain_events, chain_health or file_operations
# row is written. stranded_accumulate_preview runs the pass this way and
# writes no row at all.
#################################################################################

# Epoch seconds of a catalogue time 'YYYY-MM-DD HH:MM:SS', read as UTC (the form
# date -u and CURRENT_TIMESTAMP write). Prints nothing and returns 1 for any
# other text or a time date cannot read. The UTC read (date -d "<ts> UTC")
# mirrors calculate_orphan_age's; change the two together.
_stranded_utc_epoch() {
    local ts="${1:-}" re='^[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}$' ep
    [[ "$ts" =~ $re ]] || return 1
    ep=$(date -d "${ts} UTC" +%s 2>/dev/null) || return 1
    [[ "$ep" =~ ^-?[0-9]+$ ]] || return 1
    printf '%s' "$ep"
}

# A decimal digit string as a base-10 number without leading zeros (never
# octal), capped at 15 digits so bash arithmetic cannot overflow (no age in
# days comes near it).
_stranded_dec() {
    local d="${1#"${1%%[!0]*}"}"
    d="${d:-0}"
    [[ ${#d} -gt 15 ]] && d=999999999999999
    printf '%s' "$d"
}

# _stranded_find0 <find arguments>: run find with those arguments followed by
# -print0 and store every path it prints in _sa_found (an array the caller
# declares). Returns 1, with _sa_found emptied, when find fails, its exit
# status is not seen, or it prints a path that is not absolute (every
# starting point given here is absolute). So a failed listing is never taken
# for an empty one. Reads through process substitution: no temporary file is
# written.
_stranded_find0() {
    local -a raw=()
    local e st=""
    _sa_found=()
    mapfile -d '' -t raw < <(find "$@" -print0 2>/dev/null; printf 'rc=%s\0' "$?")
    for e in "${raw[@]}"; do
        if [[ -z "$st" && "$e" == /* ]]; then
            _sa_found+=("$e")
        elif [[ -z "$st" && "$e" =~ ^rc=[0-9]+$ ]]; then
            st="${e#rc=}"
        else
            _sa_found=()
            return 1
        fi
    done
    if [[ "$st" != "0" ]]; then
        _sa_found=()
        return 1
    fi
    return 0
}

# LIVE-CHAIN TEST of the stranded-accumulate pass: the find of the *.data files
# directly in <vm_dir>. run_retention_for_vm's accumulate branch and
# _remove_orphan_period's keep-last probe run the same find (here with -print0
# through _stranded_find0, so a failed find is never taken for an empty one);
# change all three together. It is the pass's candidate test, and what it
# lists is the FLAT CHAIN's *.data files. Stores them in _sa_found (the
# caller's array); returns 1, with _sa_found emptied, when find fails.
# _remove_orphan_period's keep-last block also runs a narrowed variant of this
# find (its preview's second probe); change it with the three.
_stranded_live_chain_test() {
    _stranded_find0 "${1:-}" -maxdepth 1 -type f -name "*.data"
}

# The FLAT CHAIN's entries other than its *.data files, stored in _sa_found
# (the caller's array): first the regular files directly in <vm_dir> with one
# of the chain-artefact names below, then the real directories (not symbolic
# links) checkpoints, tpm-state and config. These names and directories are a
# COPY of the file classes and directories that _archive_chain_files
# (vmbackup.sh) moves out of a chain's folder, minus its *.data classes (those
# belong to the LIVE-CHAIN TEST, _stranded_live_chain_test); change the two
# together. _sd_classify (155) holds a copy of them too, among what vmbackup
# writes at the top of a VM's folder: a name or directory changed here is
# changed there. Returns 1, with _sa_found emptied, when the listing fails.
_stranded_list_flat_other() {
    local d="${1:-}" e
    local -a files=()
    _stranded_find0 "$d" -maxdepth 1 -type f \( -name "virtnbdbackup.*.xml" \
        -o -name "vmconfig.virtnbdbackup.*.xml" -o -name "*.cpt" -o -name "*.data.chksum" \
        -o -name "*.qcow.json" -o -name "*_VARS.fd" -o -name "*_VARS.fd.virtnbdbackup.*" \
        -o -name "OVMF_CODE*.fd" -o -name "OVMF_CODE*.fd.virtnbdbackup.*" \) || return 1
    for e in "${_sa_found[@]}"; do
        [[ "$e" == *.data ]] || files+=("$e")
    done
    for e in checkpoints tpm-state config; do
        if [[ -d "$d/$e" && ! -L "$d/$e" ]]; then
            files+=("$d/$e")
        fi
    done
    _sa_found=("${files[@]}")
    return 0
}

# Whether anything of the RECLAIM SET is left in <vm_dir> (the pass's
# chain_health step). Returns 0 when something is (a VM-root .archives entry
# of any type, a *.data file found by the LIVE-CHAIN TEST, or another FLAT
# CHAIN entry), 1 when nothing is, and 2 when a listing fails and it cannot
# tell. Overwrites the caller's _sa_found.
_stranded_set_left() {
    local d="${1:-}"
    [[ -e "$d/.archives" || -L "$d/.archives" ]] && return 0
    _stranded_live_chain_test "$d" || return 2
    [[ ${#_sa_found[@]} -gt 0 ]] && return 0
    _stranded_list_flat_other "$d" || return 2
    [[ ${#_sa_found[@]} -gt 0 ]] && return 0
    return 1
}

# One retention_events row of the stranded-accumulate pass, written through
# log_retention_action (so nothing is written under the global dry run). No
# row when the pass runs without rows (stranded_accumulate_preview) or when
# the writer is not defined.
# Args: rows action vm target_type target_path max age freed preserve_reason trigger success
_stranded_row() {
    [[ "$1" == "true" ]] || return 0
    declare -f log_retention_action >/dev/null 2>&1 || return 0
    log_retention_action "$2" "$3" "$4" "$5" "accumulate" "accumulate" \
        "$6" "0" "$7" "$8" "$9" "${10}" "${11}" "orphan_retention"
}

# Records of the part of a stranded flat chain that ONE real pass removed: the
# retention_events 'delete' row and the file_operations row, both carrying
# the bytes of what it removed as measured before removal, and an INFO line.
# Args: rows vm_name vm_dir max age entries_removed entries_listed bytes gone_path what trigger
_stranded_flat_records() {
    local rows="$1" vm_name="$2" vm_dir="$3" max="$4" age="$5" n="$6" total="$7"
    local bytes="$8" gone="$9" what="${10}" trigger="${11}" src
    _stranded_row "$rows" "delete" "$vm_name" "stranded_flat_chain" "$vm_dir" "$max" "$age" "$bytes" \
        "" "$trigger" "true"
    # log_file_operation measures its path itself (du) when the size it is
    # given is not above 0. So a 0-byte removal is recorded against an entry
    # this pass removed (gone), and 0 is recorded - never the size of what
    # stays in the VM folder.
    src="$vm_dir"
    [[ "$bytes" -gt 0 ]] || src="$gone"
    if declare -f log_file_operation >/dev/null 2>&1; then
        log_file_operation "delete" "$vm_name" "$src" "" "flat_chain" \
            "Stranded accumulate flat chain in $vm_dir: $n of $total entries ($what)" \
            "_stranded_accum_pass" "true" "" "$bytes"
    fi
    log_info "retention_module.sh" "_stranded_accum_pass" \
        "Removed stranded accumulate flat chain: $vm_dir ($n of $total entries, ${bytes} bytes; $what)"
}

# THE PASS for ONE VM (see the section banner).
# Called by run_orphan_retention_for_vm, after its RETENTION_ORPHAN_ENABLED
# check, unknown-policy refusal and MIN/MAX check and before its period-orphan
# handling. Also called, as a dry run that writes no row, by
# stranded_accumulate_preview.
# A CANDIDATE is configured daily, weekly, monthly or never. For a CANDIDATE
# it decides in the banner's ORDER: the LIVE-CHAIN TEST; the settings (digit
# strings read in base 10, the minimum below the maximum - its own check,
# because the caller's reads a leading zero as octal); the flip; the age; the
# removal guards; the removal. The first step that keeps everything decides
# alone, and its report is the VM's only report of the pass. The age comes
# only from the catalogue: A, K, R and T as the banner defines them, with no
# vm_backups row of the VM from another config instance. A flip the
# catalogue does not establish is kept, and the WARN names the condition that
# failed. The newer-backup guard (the keep-last analogue) applies only to a
# VM now daily, weekly or monthly: a VM now never sheds everything, the last
# copy included.
# Args: $1 vm_name
#       $2 dry_run (true|false). RETENTION_ORPHAN_DRY_RUN=true makes the pass
#          a dry run whatever this says.
#       $3 trigger (the triggered_by of its rows)
#       $4 preview (optional, default false). true = the preview of a
#          simulated backup: no retention_events row at all, and the
#          newer-backup guard takes the period folder that backup creates as
#          present.
# Returns: 1 only when a removal failed (an ERROR and an error/rm_failed row,
#          written after the records of what it did remove; the next pass
#          takes up the rest). 0 otherwise: reclaimed, kept, refused, or not
#          a candidate.
_stranded_accum_pass() {
    local vm_name="${1:-}" dry_run="${2:-false}" trigger="${3:-orphan_retention}" preview="${4:-false}"
    local rows=true
    [[ "$preview" == "true" ]] && rows=false

    # Positive, fail-closed policy test on the CONFIGURED value: it must be
    # recognised and exactly daily, weekly, monthly or never (never from a
    # VM_POLICY entry, the instance default or an EXCLUDE_PATTERNS match).
    # LOG_FILE is emptied and stderr dropped for this one call, so the
    # predicate's own debug trace for an unrecognised value stays out: a VM
    # this pass does not handle gets no line at all
    # (stranded_accumulate_preview is called for every VM a dry run backs up).
    # The capture is copied from _accumulate_retain_points_pass; change the two
    # together.
    local _sa_raw _sa_rc
    _sa_raw=$(LOG_FILE='' vm_configured_policy_is_known "$vm_name" 2>/dev/null; _sa_prc=$?; printf x; exit "$_sa_prc")
    _sa_rc=$?
    _sa_raw="${_sa_raw%x}"
    [[ $_sa_rc -eq 0 ]] || return 0
    case "$_sa_raw" in
        daily|weekly|monthly|never) ;;
        *) return 0 ;;
    esac

    # Folder resolution, copied from _accumulate_retain_points_pass; change the
    # two together.
    if [[ "${BACKUP_PATH:-}" != /* ]]; then
        log_error "retention_module.sh" "_stranded_accum_pass" \
            "BACKUP_PATH '${BACKUP_PATH:-}' is not an absolute path - nothing in the folder of VM '$vm_name' is reclaimed as a stranded accumulate chain (fail-closed)"
        return 0
    fi
    local safe_name
    if ! safe_name=$(vm_fs_name "$vm_name" 2>/dev/null) \
        || [[ -z "$safe_name" || "$safe_name" == "." || "$safe_name" == ".." || "$safe_name" == */* ]]; then
        log_error "retention_module.sh" "_stranded_accum_pass" \
            "Cannot resolve the backup folder of VM '$vm_name' - nothing in it is reclaimed as a stranded accumulate chain (fail-closed)"
        return 0
    fi
    local vm_dir="${BACKUP_PATH}${safe_name}"
    local arch_dir="${vm_dir}/.archives"
    # A VM folder that is itself a symbolic link is not taken as a directory:
    # the LIVE-CHAIN TEST's find does not follow it, so nothing is reclaimed.
    [[ -d "$vm_dir" && ! -L "$vm_dir" ]] || return 0

    # Step 1. CANDIDATE? This is the LIVE-CHAIN TEST
    # (_stranded_live_chain_test); what it lists is also the FLAT CHAIN's
    # *.data files. A test that cannot run keeps everything and is reported as
    # a safety refusal, before any setting or the catalogue is read.
    local -a _sa_found=() flat_data=()
    if ! _stranded_live_chain_test "$vm_dir"; then
        log_error "retention_module.sh" "_stranded_accum_pass" \
            "Cannot run the live-chain test on the folder of VM '$vm_name' ($vm_dir): whether it holds a stranded accumulate chain is unknown - everything in it is kept (fail-closed)"
        _stranded_row "$rows" "error" "$vm_name" "stranded_accumulate" "$vm_dir" "" "" "0" \
            "safety_check_failed" "$trigger" "false"
        return 0
    fi
    flat_data=("${_sa_found[@]}")
    if [[ ${#flat_data[@]} -eq 0 && ! -e "$arch_dir" && ! -L "$arch_dir" ]]; then
        return 0
    fi

    # Step 2, the settings. RETENTION_ORPHAN_MAX/MIN_AGE_DAYS are read as
    # run_orphan_retention_for_vm reads them and used only as strings of
    # decimal digits read in base 10, and the minimum must be below the
    # maximum. The caller's own MIN/MAX check reads a leading zero as octal,
    # so it lets MIN 010 / MAX 9 (as 8 < 9) and MIN 09 / MAX 8 (an arithmetic
    # error: its test fails) through; the pair is checked again here. Either
    # refusal is the VM's only report of this pass. The step comes after the
    # candidate test, so a VM that is not a candidate hears nothing of it.
    local max_raw="${RETENTION_ORPHAN_MAX_AGE_DAYS:-90}" min_raw="${RETENTION_ORPHAN_MIN_AGE_DAYS:-7}"
    local bad="" max min
    [[ "$max_raw" =~ ^[0-9]+$ ]] || bad="RETENTION_ORPHAN_MAX_AGE_DAYS='$max_raw'"
    [[ "$min_raw" =~ ^[0-9]+$ ]] || bad="${bad:+$bad and }RETENTION_ORPHAN_MIN_AGE_DAYS='$min_raw'"
    if [[ -n "$bad" ]]; then
        log_error "retention_module.sh" "_stranded_accum_pass" \
            "Invalid $bad (want a whole number of days: digits only) - the stranded accumulate chain of VM '$vm_name' in $vm_dir is kept (fail-closed)"
        return 0
    fi
    # _accum_dec_gt compares decimal strings without arithmetic: no leading
    # zero is read as octal and no length overflows.
    if ! _accum_dec_gt "$max_raw" "$min_raw"; then
        log_error "retention_module.sh" "_stranded_accum_pass" \
            "Invalid RETENTION_ORPHAN_MIN_AGE_DAYS='$min_raw' / RETENTION_ORPHAN_MAX_AGE_DAYS='$max_raw': read in base 10 (a leading zero is not octal), the minimum age is not below the maximum age - the stranded accumulate chain of VM '$vm_name' in $vm_dir is kept (fail-closed)"
        return 0
    fi
    max=$(_stranded_dec "$max_raw")
    min=$(_stranded_dec "$min_raw")

    # DRY: the dry_run argument, RETENTION_ORPHAN_DRY_RUN, or the global dry
    # run. RETENTION_ORPHAN_DRY_RUN counts whatever dry_run this pass is
    # given, so the setting holds here even for a caller that does not pass
    # it on. Deciding it reports nothing.
    local dry=false
    if [[ "$dry_run" == "true" ]]; then  # [DRY-RUN-KEEPER: local-param polarity preserved, see 109-phase7-spec.md §1.3.3]
        dry=true
    elif [[ "${RETENTION_ORPHAN_DRY_RUN:-false}" == "true" ]]; then
        dry=true    # the setting holds on every path, whatever dry_run was passed
    elif ! declare -F is_dry_run >/dev/null 2>&1 || is_dry_run; then
        dry=true    # without the predicate a dry run cannot be ruled out: read only
    fi

    # Step 3. The flip that stranded it, from ONE catalogue read (all fields
    # from one snapshot), parsed without a here-string (no temporary file):
    #   A = the latest vm_backups row under accumulate;
    #   K = the row the change is dated from: the first successful backup
    #       after A, else the first 'excluded' never row of the latest
    #       stretch on never, else the first row after A (C); c_id, c_sess
    #       and c_pol hold its fields;
    #   R = the policy_change of that same change recorded in K's session,
    #       where the banner's AGE part lets K date it;
    #   T = R's timestamp;
    #   X = the VM's vm_backups rows from another config instance's sessions.
    # Every condition below must hold. The first one that fails keeps
    # everything, and the WARN names it.
    local db_path="${VMBACKUP_DB:-${BACKUP_PATH%/}/_state/vmbackup.db}"
    local inst="${CONFIG_INSTANCE:-default}"
    local rec rec_rc rest why="" now_epoch a_epoch="" t_epoch=""
    local a_id="" a_at="" c_id="" c_sess="" c_pol="" r_id="" t_at="" n_later="" n_succ="" n_other=""
    local -a fl=()
    now_epoch=$(date +%s)
    # The RUNNING SESSION (copilot/152): the catalogue session this run
    # writes its own rows to. None under a global dry run (no session is
    # started), in the preview, or when the run's session did not start; and
    # none when is_dry_run is not defined (a dry run cannot be ruled out).
    # Only a move back from never recorded in it stops a change to never from
    # dating the change (sqlite_get_vm_accumulate_flip's 4th argument).
    local run_sess=""
    if [[ "$preview" != "true" ]] && declare -F is_dry_run >/dev/null 2>&1 && ! is_dry_run; then
        run_sess="${SQLITE_CURRENT_SESSION_ID:-}"
    fi
    rec=$(sqlite_get_vm_accumulate_flip "$db_path" "$vm_name" "$inst" "$run_sess" 2>/dev/null)
    rec_rc=$?
    if [[ $rec_rc -eq 1 ]]; then
        why="there is no catalogue file at $db_path"
    elif [[ $rec_rc -ne 0 ]]; then
        why="the catalogue $db_path could not be read (rc $rec_rc)"
    elif [[ "$rec" == *$'\n'* ]]; then
        why="the catalogue's answer could not be parsed"
    else
        rest="$rec"
        while [[ "$rest" == *'|'* ]]; do
            fl+=("${rest%%|*}")
            rest="${rest#*|}"
        done
        fl+=("$rest")
        if [[ ${#fl[@]} -ne 10 ]]; then
            why="the catalogue's answer could not be parsed"
        else
            a_id="${fl[0]}"; a_at="${fl[1]}"; c_id="${fl[2]}"; c_sess="${fl[3]}"; c_pol="${fl[4]}"
            r_id="${fl[5]}"; t_at="${fl[6]}"; n_later="${fl[7]}"; n_succ="${fl[8]}"; n_other="${fl[9]}"
            if [[ ! "$a_id" =~ ^[0-9]*$ || ! "$c_id" =~ ^[0-9]*$ || ! "$r_id" =~ ^[0-9]*$ \
                || ! "$n_later" =~ ^[0-9]+$ || ! "$n_succ" =~ ^[0-9]+$ || ! "$n_other" =~ ^[0-9]+$ ]]; then
                why="the catalogue's answer could not be parsed"
            fi
        fi
    fi
    if [[ -z "$why" ]]; then
        if [[ -z "$a_id" ]]; then
            why="no backup of it under accumulate is recorded (no vm_backups row with rotation_policy 'accumulate'), so the catalogue shows no change away from accumulate"
        elif [[ -z "$c_id" ]]; then
            why="no backup of it is recorded after its last accumulate backup (vm_backups id $a_id), so no vm_backups row shows its recorded policy changing from accumulate - as on the night a successful backup records a change to a periodic policy, whose own vm_backups row is written after its retention"
        elif [[ "$c_pol" != "daily" && "$c_pol" != "weekly" && "$c_pol" != "monthly" && "$c_pol" != "never" ]]; then
            why="its first backup recorded after its last accumulate backup or, when that one records daily, weekly, monthly or never, its first successful backup after it (vm_backups id $c_id) records rotation policy '$c_pol', which is not daily, weekly, monthly or never"
        elif [[ -z "$r_id" ]]; then
            if [[ ! "$n_succ" =~ ^0+$ ]]; then
                why="the run of its first successful backup after its last accumulate backup (vm_backups id $c_id, session ${c_sess:-none}) recorded no policy_change from accumulate to $c_pol that can date the change (one to never dates it only when that backup is also its first backup after its last accumulate backup): the change is dated by the record of it made by the run of its first successful backup under the new policy"
            elif [[ "$c_pol" == "never" ]]; then
                why="no successful backup of it is recorded after its last accumulate backup (vm_backups id $a_id), and no change to never dates it (run checked: vm_backups id $c_id, session ${c_sess:-none}): a change to never dates it only through the policy_change from accumulate to never recorded by the first run after its last accumulate backup that excluded it as never with no backup recorded under daily, weekly or monthly after it, and only while this run has recorded no change from accumulate to daily, weekly or monthly after that record - so the chain is kept until that holds or a successful backup under the new policy records the change; as for a change to never made before vmbackup recorded changes to never, or a VM moved back from never before its first successful backup"
            else
                why="no successful backup of it is recorded after its last accumulate backup (vm_backups id $a_id), and no run has excluded it as never since its last backup recorded under daily, weekly or monthly: the change is dated by the first successful backup under the new policy (or, should it go back to never, by the change to never recorded by the first run that then excludes it), so the chain is kept until one is recorded - as after runs that skipped the VM (shut off and unchanged, or its lock held) or failed, or a VM moved back from never before its first successful backup"
            fi
        elif [[ ! "$n_later" =~ ^0+$ ]]; then
            why="a policy_change recorded after the change (config_events id $r_id) sets its rotation policy back to accumulate"
        elif ! a_epoch=$(_stranded_utc_epoch "$a_at"); then
            why="the time of its last accumulate backup (vm_backups id $a_id: '$a_at') cannot be read as a UTC time"
        elif ! t_epoch=$(_stranded_utc_epoch "$t_at"); then
            why="the time of the policy change (config_events id $r_id: '$t_at') cannot be read as a UTC time"
        elif (( a_epoch > t_epoch )); then
            why="its last accumulate backup (vm_backups id $a_id, $a_at UTC) is recorded after the policy change (config_events id $r_id, $t_at UTC)"
        elif (( t_epoch > now_epoch )); then
            why="the policy change (config_events id $r_id) is recorded in the future ($t_at UTC)"
        elif [[ ! "$n_other" =~ ^0+$ ]]; then
            why="$n_other of its backup records (vm_backups) belong to sessions of another config instance (not '$inst'): instances that share one BACKUP_PATH share this catalogue, another instance's records can show a change this instance never made, and this pass cannot see that instance's configured policy"
        fi
    fi
    if [[ -n "$why" ]]; then
        log_warn "retention_module.sh" "_stranded_accum_pass" \
            "VM '$vm_name' (policy $_sa_raw): the accumulate chain left in $vm_dir is KEPT - the catalogue does not establish the change from accumulate that stranded it: $why"
        _stranded_row "$rows" "skip" "$vm_name" "stranded_accumulate" "$vm_dir" "$max" "" "0" \
            "flip_unestablished" "$trigger" "true"
        return 0
    fi

    # Step 4. The age: below RETENTION_ORPHAN_MAX_AGE_DAYS everything is kept,
    # with nothing at WARN or ERROR. Whole days, counted as calculate_orphan_age
    # counts them; change the two together.
    local age stage
    age=$(( (now_epoch - t_epoch) / 86400 ))
    if (( age < max )); then
        stage="ageing"
        (( age < min )) && stage="protected (under RETENTION_ORPHAN_MIN_AGE_DAYS=$min)"
        log_debug "retention_module.sh" "_stranded_accum_pass" \
            "Stranded accumulate chain of VM '$vm_name' in $vm_dir: policy changed from accumulate to $c_pol at $t_at UTC, ${age}d ago < RETENTION_ORPHAN_MAX_AGE_DAYS=$max - $stage, kept"
        return 0
    fi

    # Step 5. Removal guards, in order; the first that fails keeps everything.
    # (a) Protection: the VM's 'accumulate' chain_health row, read as
    # _accumulate_retain_points_pass reads it (an unreadable flag counts as
    # protected); change the two together.
    local pc pc_rc
    pc=$(sqlite_get_protected_chain_count "$db_path" "$vm_name" "accumulate" 2>/dev/null)
    pc_rc=$?
    if [[ $pc_rc -ne 0 || ! "$pc" =~ ^[0-9]+$ ]]; then
        log_warn "retention_module.sh" "_stranded_accum_pass" \
            "Cannot read the protection state of VM '$vm_name' (rc $pc_rc) - treated as protected: the stranded accumulate chain in $vm_dir is kept (fail-closed)"
        _stranded_row "$rows" "skip" "$vm_name" "stranded_accumulate" "$vm_dir" "$max" "$age" "0" \
            "protected" "$trigger" "true"
        return 0
    fi
    if [[ ! "$pc" =~ ^0+$ ]]; then
        log_info "retention_module.sh" "_stranded_accum_pass" \
            "Skipping the stranded accumulate chain of VM '$vm_name' in $vm_dir: it is protected (purge_eligible=0 on its 'accumulate' chain record)"
        _stranded_row "$rows" "skip" "$vm_name" "stranded_accumulate" "$vm_dir" "$max" "$age" "0" \
            "protected" "$trigger" "true"
        return 0
    fi

    # (b) A newer backup: the keep-last analogue, ONLY for a VM now daily,
    # weekly or monthly. It needs a successful backup after A AND a period
    # folder.
    #  - The preview takes the period folder as present: the backup it
    #    simulates creates the VM's current one before a real run's Tier 2.
    #    It counts nothing else of that backup (that backup's vm_backups row is
    #    written after retention).
    #  - A VM now never sheds everything, the last copy included (operator
    #    decisions of 2026-09-22 and 2026-09-28), so (b) does not apply to it.
    #    Any other configured value keeps the guard (fail-closed).
    local nper="" no_newer=""
    if [[ "$_sa_raw" != "never" ]]; then
        if [[ "$n_succ" =~ ^0+$ ]]; then
            no_newer="no successful backup of it is recorded after its last accumulate backup (vm_backups id $a_id)"
        elif [[ "$preview" != "true" ]]; then
            nper=$(get_vm_periods "$vm_dir" 2>/dev/null | grep -c . || true)
            if [[ ! "$nper" =~ ^[0-9]+$ || "$nper" =~ ^0+$ ]]; then
                no_newer="$vm_dir holds no period folder"
            fi
        fi
    fi
    if [[ -n "$no_newer" ]]; then
        log_warn "retention_module.sh" "_stranded_accum_pass" \
            "VM '$vm_name' (policy $_sa_raw): the stranded accumulate chain in $vm_dir is KEPT - there is no newer backup to fall back on: $no_newer"
        _stranded_row "$rows" "skip" "$vm_name" "stranded_accumulate" "$vm_dir" "$max" "$age" "0" \
            "no_newer_backup" "$trigger" "true"
        return 0
    fi

    # (c) Safety: .archives itself, every listing of the RECLAIM SET, and the
    # size of .archives and of each FLAT CHAIN entry (du -sb). All are
    # measured before anything is removed.
    local saf="" e found has_arch=false arch_bytes=0 flat_bytes=0 b i
    local -a chains=() flat_other=() other_sz=() data_sz=() targets=()
    if [[ -e "$arch_dir" || -L "$arch_dir" ]]; then
        has_arch=true
        if [[ -L "$arch_dir" ]]; then
            saf="$arch_dir is a symbolic link"
        elif [[ ! -d "$arch_dir" ]]; then
            saf="$arch_dir is not a directory"
        elif ! _is_safe_to_remove "$arch_dir"; then
            saf="$arch_dir fails the safety check (_is_safe_to_remove)"
        elif ! _stranded_find0 "$arch_dir" -mindepth 1 -maxdepth 1 -type d -name "chain-*"; then
            saf="listing the archived chains in $arch_dir failed"
        else
            chains=("${_sa_found[@]}")
        fi
    fi
    if [[ -z "$saf" ]]; then
        if _stranded_list_flat_other "$vm_dir"; then
            flat_other=("${_sa_found[@]}")
        else
            saf="listing the chain files in $vm_dir failed"
        fi
    fi
    targets=("${flat_other[@]}")
    [[ "$has_arch" == "true" ]] && targets+=("$arch_dir")
    targets+=("${flat_data[@]}")
    # With no target, the two find "${targets[@]}" calls below would run with
    # no path and search the working directory instead: nothing to reclaim.
    # (A CANDIDATE held a *.data file or a .archives entry at step 1, but
    # .archives can be removed by something else since.)
    [[ ${#targets[@]} -gt 0 ]] || return 0
    if [[ -z "$saf" ]]; then
        if ! found=$(find "${targets[@]}" -type l -print -quit 2>/dev/null); then
            saf="listing the stranded chain failed"
        elif [[ -n "$found" ]]; then
            saf="$found is a symbolic link"
        fi
    fi
    if [[ -z "$saf" && "$has_arch" == "true" ]]; then
        if ! arch_bytes=$(du -sb -- "$arch_dir" 2>/dev/null | cut -f1) || [[ ! "$arch_bytes" =~ ^[0-9]+$ ]]; then
            saf="measuring the size of $arch_dir failed"
        fi
    fi
    if [[ -z "$saf" ]]; then
        for (( i = 0; i < ${#flat_other[@]}; i++ )); do
            if ! b=$(du -sb -- "${flat_other[i]}" 2>/dev/null | cut -f1) || [[ ! "$b" =~ ^[0-9]+$ ]]; then
                saf="measuring the size of ${flat_other[i]} failed"
                break
            fi
            other_sz[i]="$b"
            flat_bytes=$(( flat_bytes + b ))
        done
    fi
    if [[ -z "$saf" ]]; then
        for (( i = 0; i < ${#flat_data[@]}; i++ )); do
            if ! b=$(du -sb -- "${flat_data[i]}" 2>/dev/null | cut -f1) || [[ ! "$b" =~ ^[0-9]+$ ]]; then
                saf="measuring the size of ${flat_data[i]} failed"
                break
            fi
            data_sz[i]="$b"
            flat_bytes=$(( flat_bytes + b ))
        done
    fi
    if [[ -n "$saf" ]]; then
        log_error "retention_module.sh" "_stranded_accum_pass" \
            "Refusing to reclaim the stranded accumulate chain of VM '$vm_name' in $vm_dir: $saf - everything is kept"
        _stranded_row "$rows" "error" "$vm_name" "stranded_accumulate" "$vm_dir" "$max" "$age" "0" \
            "safety_check_failed" "$trigger" "false"
        return 0
    fi

    # (d) No entry other than a directory may be modified after the flip (a
    # veto only).
    local veto=""
    if ! found=$(find "${targets[@]}" ! -type d -newermt "@$t_epoch" -print -quit 2>/dev/null); then
        veto="the modification times of its entries cannot be read"
    elif [[ -n "$found" ]]; then
        veto="$found was modified after the policy change ($t_at UTC)"
    fi
    if [[ -n "$veto" ]]; then
        log_warn "retention_module.sh" "_stranded_accum_pass" \
            "VM '$vm_name': the stranded accumulate chain in $vm_dir is KEPT - $veto"
        _stranded_row "$rows" "skip" "$vm_name" "stranded_accumulate" "$vm_dir" "$max" "$age" "0" \
            "newer_than_flip" "$trigger" "true"
        return 0
    fi

    # (e) Recordability: nothing is removed unless its removal can be
    # recorded. This is the test the accumulate cap applies (_accum_writer_ok):
    # sqlite_log_chain_event defined and SQLITE_MODULE_AVAILABLE 1. It is not 1
    # when the catalogue failed to initialise or refused a schema migration,
    # even though the catalogue file may still be readable above. A dry run
    # decides the same way, so it names nothing then.
    if ! _accum_writer_ok; then
        log_error "retention_module.sh" "_stranded_accum_pass" \
            "Refusing to reclaim the stranded accumulate chain of VM '$vm_name' in $vm_dir: the catalogue writer is unavailable (sqlite_log_chain_event not defined, or SQLITE_MODULE_AVAILABLE is not 1 - the catalogue failed to initialise or refused a schema migration), so no removal could be recorded - everything is kept"
        return 0
    fi

    # Step 6. The removal, or in a dry run its preview.
    local nflat what
    nflat=$(( ${#flat_other[@]} + ${#flat_data[@]} ))
    what="policy changed from accumulate to $c_pol at $t_at UTC, $age days ago; RETENTION_ORPHAN_MAX_AGE_DAYS=$max"

    if [[ "$dry" == "true" ]]; then
        if [[ "$has_arch" == "true" ]]; then
            log_info "retention_module.sh" "_stranded_accum_pass" \
                "[DRY RUN] Would remove stranded accumulate archives: $arch_dir (${arch_bytes} bytes; $what)"
            _stranded_row "$rows" "delete" "$vm_name" "stranded_archives" "$arch_dir" "$max" "$age" "$arch_bytes" \
                "" "$trigger" "dry_run"
        fi
        if [[ $nflat -gt 0 ]]; then
            log_info "retention_module.sh" "_stranded_accum_pass" \
                "[DRY RUN] Would remove stranded accumulate flat chain: $vm_dir ($nflat entries, ${flat_bytes} bytes; $what)"
            _stranded_row "$rows" "delete" "$vm_name" "stranded_flat_chain" "$vm_dir" "$max" "$age" "$flat_bytes" \
                "" "$trigger" "dry_run"
        fi
        return 0
    fi

    # Real removal. The chain_deleted figures of each archived chain are
    # measured first, before anything is removed. An entry counts as removed
    # when it is gone. A step fails when rm reports failure or the entry is
    # still there. Each target's records follow its last removal in this
    # pass, and all of them are written before the pass returns.
    local rm_rc=0 p rp last="" n_done=0 b_done=0 flat_rec=false left_rc
    local fail_e="" fail_tt="" fail_tp="" fail_msg=""
    local -a chain_bytes=() chain_pts=()
    for (( i = 0; i < ${#chains[@]}; i++ )); do
        b=$(du -sb -- "${chains[i]}" 2>/dev/null | cut -f1)
        [[ "$b" =~ ^[0-9]+$ ]] || b=0
        p=0
        if rp=$(_accum_restore_points "${chains[i]}"); then
            p="${rp%% *}"
        fi
        [[ "$p" =~ ^[0-9]+$ ]] || p=0
        chain_bytes[i]="$b"
        chain_pts[i]="$p"
    done

    # 1. The flat chain's entries other than its *.data files.
    for (( i = 0; i < ${#flat_other[@]}; i++ )); do
        e="${flat_other[i]}"
        rm -rf --one-file-system -- "$e"
        rm_rc=$?
        if [[ ! -e "$e" && ! -L "$e" ]]; then
            n_done=$(( n_done + 1 ))
            b_done=$(( b_done + other_sz[i] ))
            last="$e"
        fi
        if [[ $rm_rc -ne 0 || -e "$e" || -L "$e" ]]; then
            fail_e="$e"; fail_tt="stranded_flat_chain"; fail_tp="$vm_dir"
            fail_msg="Failed to remove $e from the stranded accumulate flat chain of VM '$vm_name' (rm rc $rm_rc) - nothing further is removed this pass; the VM-root .archives (if any) and every *.data file are left in place for the next pass, and what this pass removed is recorded"
            break
        fi
    done
    # With no *.data file, the removal above is the flat chain's last. Its
    # records are written now, before .archives is removed, however long that
    # takes.
    if [[ -z "$fail_e" && ${#flat_data[@]} -eq 0 && $n_done -gt 0 ]]; then
        _stranded_flat_records "$rows" "$vm_name" "$vm_dir" "$max" "$age" "$n_done" "$nflat" \
            "$b_done" "$last" "$what" "$trigger"
        flat_rec=true
    fi
    # 2. The VM-root .archives, whole, with its records written at once.
    if [[ -z "$fail_e" && "$has_arch" == "true" ]]; then
        rm -rf --one-file-system -- "$arch_dir"
        rm_rc=$?
        local arch_gone=false
        if [[ ! -e "$arch_dir" && ! -L "$arch_dir" ]]; then
            arch_gone=true
            _stranded_row "$rows" "delete" "$vm_name" "stranded_archives" "$arch_dir" "$max" "$age" "$arch_bytes" \
                "" "$trigger" "true"
            # $arch_dir is gone, so at 0 bytes log_file_operation finds
            # nothing to measure and records 0 - never the size of another
            # path.
            if declare -f log_file_operation >/dev/null 2>&1; then
                log_file_operation "delete" "$vm_name" "$arch_dir" "" "directory" \
                    "Stranded accumulate archives ($what)" "_stranded_accum_pass" "true" "" "$arch_bytes"
            fi
        fi
        # A chain_deleted event for each archived chain the removal took away
        # whole: every one when .archives is gone, and after a failed removal
        # those it took (the next pass lists only what is left). The writer is
        # defined: guard (e) returned otherwise.
        for (( i = 0; i < ${#chains[@]}; i++ )); do
            [[ -e "${chains[i]}" || -L "${chains[i]}" ]] && continue
            sqlite_log_chain_event "chain_deleted" "$vm_name" "${chains[i]##*/}" "accumulate" \
                "$vm_dir" "$(_accum_norm_path "${chains[i]}")" "${chain_pts[i]}" "${chain_bytes[i]}" \
                "retention_orphan" "$trigger"
        done
        if [[ "$arch_gone" == "true" ]]; then
            log_info "retention_module.sh" "_stranded_accum_pass" \
                "Removed stranded accumulate archives: $arch_dir (${arch_bytes} bytes; $what)"
        fi
        if [[ $rm_rc -ne 0 || -e "$arch_dir" || -L "$arch_dir" ]]; then
            fail_e="$arch_dir"; fail_tt="stranded_archives"; fail_tp="$arch_dir"
            fail_msg="Failed to remove the stranded accumulate archives of VM '$vm_name': $arch_dir (rm rc $rm_rc) - nothing further is removed this pass; anything left of it and every *.data file stay for the next pass, and what this pass removed is recorded (an archived chain it removed whole as chain_deleted)"
        fi
    fi
    # 3. The flat chain's *.data files, last.
    if [[ -z "$fail_e" ]]; then
        for (( i = 0; i < ${#flat_data[@]}; i++ )); do
            e="${flat_data[i]}"
            rm -rf --one-file-system -- "$e"
            rm_rc=$?
            if [[ ! -e "$e" && ! -L "$e" ]]; then
                n_done=$(( n_done + 1 ))
                b_done=$(( b_done + data_sz[i] ))
                last="$e"
            fi
            if [[ $rm_rc -ne 0 || -e "$e" || -L "$e" ]]; then
                fail_e="$e"; fail_tt="stranded_flat_chain"; fail_tp="$vm_dir"
                fail_msg="Failed to remove $e, a *.data file of the stranded accumulate flat chain of VM '$vm_name' (rm rc $rm_rc) - nothing further is removed this pass; any *.data file left keeps it a candidate the next pass takes up again, and what this pass removed is recorded"
                break
            fi
        done
    fi
    # The flat chain's records, when not written above: what this pass
    # removed of it, also when a step failed after its first removal.
    if [[ "$flat_rec" == "false" && $n_done -gt 0 ]]; then
        _stranded_flat_records "$rows" "$vm_name" "$vm_dir" "$max" "$age" "$n_done" "$nflat" \
            "$b_done" "$last" "$what" "$trigger"
    fi
    # chain_health: the VM's 'accumulate' row is marked deleted once nothing
    # of the RECLAIM SET is left, whichever pass removed the rest. After a
    # clean pass every entry it listed is verified gone, so only an entry
    # found now keeps the row. After a failed step, only a listing that finds
    # nothing marks it.
    _stranded_set_left "$vm_dir"
    left_rc=$?
    if [[ $left_rc -eq 1 ]] || [[ -z "$fail_e" && $left_rc -eq 2 ]]; then
        if declare -f sqlite_mark_chain_deleted >/dev/null 2>&1; then
            sqlite_mark_chain_deleted "$vm_name" "accumulate" "." "retention_orphan"
        fi
    fi
    if [[ -n "$fail_e" ]]; then
        log_error "retention_module.sh" "_stranded_accum_pass" "$fail_msg"
        _stranded_row "$rows" "error" "$vm_name" "$fail_tt" "$fail_tp" "$max" "$age" "0" \
            "rm_failed" "$trigger" "false"
        return 1
    fi
    return 0
}

# Preview of the stranded-accumulate pass for a VM whose backup a dry run
# simulates (vmbackup --dry-run; backup_vm's dry-run success branch, 146 F2).
# It first applies the same RETENTION_ORPHAN_ENABLED and MIN/MAX checks as
# run_orphan_retention_for_vm, the MIN/MAX check exactly as written there
# (a leading zero read as octal); if either fails it returns at once and logs
# nothing. Then it runs the pass as a dry run (trigger post_backup) that
# writes no row. The pass's own steps still apply, in its order: for a
# candidate, a setting that is not a string of digits, or a minimum not below
# the maximum in base 10, is reported by the pass's one ERROR and nothing is
# named.
# Its "[DRY RUN] Would remove" lines name the pass's targets (the stranded
# chain, not the period folders run_orphan_retention_for_vm also handles)
# that the pass of a real post-backup run would take for the same folder and
# catalogue after that backup, whatever RETENTION_ORPHAN_DRY_RUN holds. The
# backup creates the VM's current period folder before a real run's Tier 2,
# so the newer-backup guard (applied to a VM now daily, weekly or monthly)
# takes a period folder as present. Nothing else of that backup is counted (a
# real run writes its vm_backups row only after its retention). In a real
# run, RETENTION_ORPHAN_DRY_RUN=true makes the pass itself a dry run on every
# path: it removes nothing, and after a backup it names these same targets in
# its own "[DRY RUN] Would remove" lines.
# It removes and writes nothing, and is silent for a VM that is not a
# candidate, except for the pass's one ERROR, for a VM configured daily,
# weekly, monthly or never, when BACKUP_PATH is not absolute, the VM's folder
# cannot be resolved or the live-chain test cannot run. It runs in a subshell
# and sets no trap, so the caller's variables, IFS, working directory, shell
# options and traps are untouched.
# Args: $1 vm_name
# Returns: 0 always.
stranded_accumulate_preview() {
    (
        [[ "${RETENTION_ORPHAN_ENABLED:-true}" == "true" ]] || exit 0
        _sap_max="${RETENTION_ORPHAN_MAX_AGE_DAYS:-90}"
        _sap_min="${RETENTION_ORPHAN_MIN_AGE_DAYS:-7}"
        if [[ "$_sap_min" -ge "$_sap_max" ]] 2>/dev/null; then
            exit 0
        fi
        _stranded_accum_pass "${1:-}" "true" "post_backup" "true"
    )
    return 0
}

#################################################################################
# BACKUP DIRECTORIES WHOSE VM IS NOT IN LIBVIRT (145/T1)
#
# Every retention tier runs inside backup_vm, once per VM libvirt lists, so a
# directory under BACKUP_PATH whose VM was renamed or deleted in libvirt is
# visited by none of them. run_stranded_dir_sweep runs once per FULL session
# (vmbackup.sh main: --run without --vm, real or --dry-run), after the per-VM
# loop. It deletes nothing. It:
#   - takes its own libvirt listing (lv_list_all_domains) and uses it only when
#     virsh exited 0, named at least one VM and vm_fs_name encoded every name;
#     otherwise it logs one "not checked against libvirt" WARN, classes nothing
#     and changes no absence record;
#   - classes each CANDIDATE - a directory directly under BACKUP_PATH, not a
#     symbolic link, not lost+found and not the product's own _state, _archive
#     or __HOST_CONFIG__ - PRESENT when its name is vm_fs_name or
#     vm_fs_name_legacy of ANY listed VM (whatever that VM's state, policy or
#     result tonight), else STRANDED. Names meet directory names only through
#     those two encoders, byte for byte. A directory whose name begins with '_'
#     or '.' is a candidate only when a VM name maps to it through them - a
#     listed VM's (it is then PRESENT, whatever the catalogue can say) or one
#     of the catalogue's vm_backups rows: vmbackup writes such a directory for
#     a VM named '_x' or '.x', or one whose first character vm_fs_name
#     replaces ('[lab] web' -> '_lab__web-<hash>'). One that no listed or
#     catalogue name maps to is left alone (the product's own walkers skip
#     such names, and an operator may keep data there). When the catalogue's
#     names cannot all be read and encoded, such a directory that no listed VM
#     maps to is still a candidate if a name among the rows lying inside it
#     maps to it; otherwise it is left alone that session, undecided, with a
#     WARN naming it;
#   - keeps each directory's ABSENCE RECORD, the grace clock and its countdown:
#     config_events rows with setting_name 'backup_dir' and setting_value the
#     directory's path "${BACKUP_PATH}<name>". 'backup_dir_absent' opens it
#     (its timestamp is the ABSENCE START), 'backup_dir_cleared' closes it; the
#     path's latest such row decides. A record this version opens carries
#     'own_entries' in applied_to (155); an open record without that mark was
#     opened by an earlier version, which counted period folders only (THE
#     RESTART, below). A record is open only while its stranded
#     directory gets a day count: it opens in the first session that gives one,
#     and closes when the VM is listed again (detail 'vm_present'), when the
#     path is no longer a candidate directory ('dir_gone' - only in a session
#     whose candidates are KNOWN IN FULL: BACKUP_PATH listed completely and,
#     when a '_' or '.' directory is listed, every VM name of the catalogue
#     read and encoded), or when the directory stops getting a day count
#     ('not_counted'). A directory with no open record counts from now, so the
#     first count it shows after showing none is G - never 0 - and it is not
#     due in that session: every deletion follows a countdown of at least G
#     days. The exception is a change that was not recorded - a session in
#     which the catalogue was unavailable or its open records unreadable, a
#     write that failed, or a directory the session could not see: the
#     record stays as it was, so a count that resumes afterwards keeps the
#     old absence start. THE RESTART (155): an open record of an earlier
#     version on a directory that holds any of vmbackup's own top-level
#     entries (_sd_classify) is not continued. The directory counts from now,
#     so a count it gets is G and it is not due, and a real session then
#     writes a new 'backup_dir_absent' row, with the mark, over the old one:
#     its absence start is that row's from then on (a dry run writes nothing
#     and shows the same G; with no count, the old record is closed like any
#     other, 'not_counted'). What vmbackup wrote at the top level of a
#     directory is therefore removed only after a countdown of at least G
#     days that a version with 155 started. A directory holding none of those
#     entries keeps its record's start, whoever opened it.
#     Rows are written in a real session only, after the day count
#     is decided - never in a dry run, and never when the libvirt listing, the
#     catalogue or its open records cannot be read (a failed read of one
#     directory's own backup records still closes its open record,
#     'not_counted', since it then gets no day count). The count comes from
#     this record alone, never from folder names, file times or backup age;
#   - logs one WARN per stranded directory: its path, "not in libvirt", its VM
#     name, then "<N> day(s) remaining until its backups are deleted (on or
#     after <YYYY-MM-DD>)" (under RETENTION_ORPHAN_DRY_RUN=true "would be
#     deleted", followed by " - preview only: RETENTION_ORPHAN_DRY_RUN=true")
#     or "will not be deleted automatically - <reasons>",
#     plus a note when it holds content vmbackup did not write (a top-level
#     entry that is neither a period folder nor one of vmbackup's own:
#     _sd_classify), which nothing deletes automatically: "; content vmbackup
#     did not write (<N> top-level entries) is not deleted automatically"
#     ("1 top-level entry" for one). With the countdown switched off for the
#     session (G invalid, or orphan retention disabled) nothing is counted or
#     removed and the directory is described as before 155: the note is then
#     "; its non-period content (anything other than period folders) is not
#     deleted automatically", for a directory holding anything but period
#     folders;
#   - 155: logs up to two INFO lines beside that WARN - that the directory's
#     countdown starts afresh (THE RESTART; in a dry run, that a real run
#     would start it afresh), and the names of the first five entries
#     vmbackup did not write.
#
# THE COUNT. G is RETENTION_ORPHAN_DIR_GRACE_DAYS (7 when unset), valid only as
# a whole number from 1 to 999999. S is the directory's absence start - its
# open record's timestamp, or NOW (the time the sweep read the clock) when it
# has none or its count starts afresh (THE RESTART, above) - and its DUE
# INSTANT is S + G x 86400 s. Its days remaining are
# max(0, G - ceil((NOW - S) / 86400 s)): the whole days left before the due
# instant, rounded down, so the count never shows more days than remain,
# whatever time of day each night's sweep runs. It is computed as
# floor((due instant - NOW) / 86400 s) while the due instant is ahead and 0
# once NOW has reached it - the same number exactly, an S later than NOW
# included. The directory is DUE once NOW has reached its due instant
# (floor((NOW - S) / 86400 s) >= G); a 0 can show for up to a day before
# that, and it is not due then. Its line gives the due instant's calendar
# date in local time (date +%F): the day its backups can first be deleted.
# The grace period alone decides: RETENTION_ORPHAN_MIN_AGE_DAYS,
# RETENTION_ORPHAN_MAX_AGE_DAYS and the age of any folder play no part in the
# count, the date or whether it is due. An absence start is a UTC time with a
# four-digit year (from 1970) and G has at most six digits, so every value
# stays far inside 64-bit arithmetic and every due date is expected to be one
# date +%F can write; step (f) still checks it, and a date it cannot compute
# gives the directory no day count. A day count needs a valid G, orphan
# retention enabled (RETENTION_ORPHAN_ENABLED "true"), a VM name read from
# the catalogue, a rotation policy configured for that name which the orphan
# tier accepts (the 148 refusal), its absence record read, its own entries
# listed, and at least one period folder (a real directory named YYYYMMDD,
# YYYY-Www or YYYYMM) or one of vmbackup's own top-level entries
# (_sd_classify), or no entry at all: a directory that holds only what
# vmbackup did not write gets none. Any doubt gives no number, only the
# reason.
#
# VM NAME, from the catalogue's vm_backups rows: the one vm_name of the rows
# lying inside the directory (backup_path under "<path>/"), when that name
# encodes to it. With no row inside it (a tree moved from another BACKUP_PATH;
# a folder MIG-01 renamed without rewriting its rows) it is the one vm_name of
# the whole table that vm_fs_name or vm_fs_name_legacy maps to it, whatever
# its rows' paths; only when no name maps to it, the directory's own name
# when that encodes to itself (every token and legacy slug does, which is why
# the catalogue is asked first). Otherwise - two or more names, a name
# encoding elsewhere, a name that cannot be encoded, no catalogue read -
# UNRESOLVED (shown as the directory's name).
#
# Results, kept for the rest of the session and reset at the start of every
# sweep. The reclaim step and the email report each read the ones they need;
# STRANDED_SWEEP_VM_LIST, STRANDED_DIR_DAYS and STRANDED_DIR_NONPERIOD only
# record the sweep's findings:
#   STRANDED_SWEEP_STATE      '' not run | 'unusable' listing refused |
#                             'checked' listing used
#   STRANDED_SWEEP_REASON     why the listing was refused ('unusable' only);
#                             the email report gives it
#   STRANDED_SWEEP_VM_LIST    the listing used ('checked' only)
#   per stranded directory, index i, in byte order of the directory names (a
#   name may begin with '_' or '.' - a candidate through a catalogue name, as
#   above - but is never _state, _archive, __HOST_CONFIG__ or lost+found):
#   STRANDED_DIR_PATH[i]       "${BACKUP_PATH}<name>"
#   STRANDED_DIR_PATH_SHOWN[i] that path as its log line shows it
#   STRANDED_DIR_VM[i]         its VM name; the directory's name when unresolved
#   STRANDED_DIR_VM_SHOWN[i]   that name as its log line shows it
#   STRANDED_DIR_RESOLVED[i]   true | false (false = UNRESOLVED)
#   STRANDED_DIR_FORM[i]       token  - vm_fs_name(VM name) is this directory
#                              legacy - only vm_fs_name_legacy(VM name) is
#                              none   - the name is unresolved
#   STRANDED_DIR_DAYS[i]       days remaining, or '' when it has none
#   STRANDED_DIR_DUE[i]        true when it is DUE - it has a day count and NOW
#                              has reached its due instant - else false (a
#                              days remaining of 0 alone does not make it due).
#                              This sweep's snapshot: the reclaim checks the
#                              directory again and lists libvirt again under
#                              its locks before it removes anything
#   STRANDED_DIR_NONPERIOD[i]  true when it holds anything but period folders
#   STRANDED_DIR_STATUS[i]     its WARN line's text after "(VM '<name>'): "
#   STRANDED_DIR_OWNCLOCK[i]   true when its open record is one a version with
#                              155 opened (applied_to 'own_entries'): the
#                              reclaim then also removes what vmbackup wrote
#                              at its top level. Else false - no open record,
#                              or an earlier version's
#   STRANDED_DIR_FOREIGN[i]    156: its line's clause on content vmbackup did
#                              not write, without the leading '; ' ('' when
#                              it has none); _sd_done_record adds it to the
#                              reasons of a directory the reclaim keeps
#   STRANDED_DIR_DONE[i]       156: what the reclaim did with it,
#                              "<outcome>|<reasons>" (_sd_done_record), set
#                              only in a real run without
#                              RETENTION_ORPHAN_DRY_RUN='true', for a DUE
#                              directory the reclaim took up; the sweep only
#                              empties it. The email report gives it in place
#                              of the status
# Its WARN line reads: "Backup directory <path> belongs to a VM that is not in
# libvirt (VM '<name>'): <status>". A value holding a control character is
# shown in printf %q form, so each directory keeps to one log line.
#################################################################################

# Colon-less '=': only an UNSET value takes the default; a value set to ''
# stays '' so the sweep refuses it instead of quietly using 7.
: "${RETENTION_ORPHAN_DIR_GRACE_DAYS=7}"

# Some results are read only by the email report (another file), and some by
# nothing (see the section header).
# shellcheck disable=SC2034
{
    declare -g  STRANDED_SWEEP_STATE=""
    declare -g  STRANDED_SWEEP_REASON=""
    declare -ga STRANDED_SWEEP_VM_LIST=()
    declare -ga STRANDED_DIR_PATH=()
    declare -ga STRANDED_DIR_PATH_SHOWN=()
    declare -ga STRANDED_DIR_VM=()
    declare -ga STRANDED_DIR_VM_SHOWN=()
    declare -ga STRANDED_DIR_RESOLVED=()
    declare -ga STRANDED_DIR_FORM=()
    declare -ga STRANDED_DIR_DAYS=()
    declare -ga STRANDED_DIR_DUE=()
    declare -ga STRANDED_DIR_NONPERIOD=()
    declare -ga STRANDED_DIR_STATUS=()
    declare -ga STRANDED_DIR_OWNCLOCK=()
    # 156: the check's own clause on content vmbackup did not write ('' when
    # none), and what the reclaim did with a directory it acted on
    # (_sd_done_record; read by the email report)
    declare -ga STRANDED_DIR_FOREIGN=()
    declare -ga STRANDED_DIR_DONE=()
}

# Decode the hex that the sweep's catalogue readers (lib/sqlite_ro.sh) print
# back to its bytes. Prints them followed by a sentinel 'x', so a caller keeps
# any trailing newline:  v=$(_sd_unhex "$h") || <fail>; v="${v%x}"
# Returns 1 for input that is not whole pairs of hex digits.
_sd_unhex() {
    local _h="${1:-}" _esc="" _i=0
    [[ "$_h" =~ ^([0-9A-Fa-f][0-9A-Fa-f])*$ ]] || return 1
    for (( _i = 0; _i < ${#_h}; _i += 2 )); do
        _esc+="\\x${_h:_i:2}"
    done
    printf '%b' "${_esc}x"
}

# A value as a log line shows it: unchanged, or in printf %q form when it
# holds a control character (a newline would split the line).
_sd_shown() {
    local _v="${1:-}"
    if [[ "$_v" == *[[:cntrl:]]* ]]; then
        printf '%q' "$_v"
    else
        printf '%s' "$_v"
    fi
}

# Whether VM name $1 maps to directory name $2 through the encoders. Prints
# 'token' when vm_fs_name($1) is $2, else 'legacy' when vm_fs_name_legacy($1)
# is $2, and returns 0; returns 1 (printing nothing) when neither is, or when
# either argument is empty.
_sd_maps_to() {
    local _n="${1:-}" _d="${2:-}" _t=""
    [[ -n "$_n" && -n "$_d" ]] || return 1
    if _t=$(vm_fs_name "$_n" 2>/dev/null) && [[ -n "$_t" && "$_t" == "$_d" ]]; then
        printf '%s' "token"
        return 0
    fi
    _t=$(vm_fs_name_legacy "$_n")
    if [[ -n "$_t" && "$_t" == "$_d" ]]; then
        printf '%s' "legacy"
        return 0
    fi
    return 1
}

# Write one absence-record row for a path. Real session only: returns at once
# in a dry run. The sweep calls it only once the directory's day count (or
# its presence) is decided, and only when the catalogue and its open records
# were read - a failed read of one directory's own backup records does not
# stop it: step (g) then closes that directory's record. The reclaim calls it
# to close the record of a directory it has emptied ('reclaimed').
# Args: $1 event_type  $2 path  $3 vm_name  $4 detail
#       $5 applied_to (optional; 155): 'own_entries' on the 'backup_dir_absent'
#          row with which this version opens a record, '' on every other row
_sd_record() {
    local _et="${1:-}" _path="${2:-}" _vm="${3:-}" _detail="${4:-}" _scope="${5:-}"
    is_dry_run && return 0
    if declare -F sqlite_log_config_event >/dev/null 2>&1 \
        && sqlite_log_config_event "$_et" "" "$_vm" "backup_dir" "$_path" "" "$_scope" \
               "run_stranded_dir_sweep" "$_detail"; then
        log_debug "retention_module.sh" "run_stranded_dir_sweep" \
            "Absence record written: $_et ($_detail) for $(_sd_shown "$_path")"
        return 0
    fi
    log_warn "retention_module.sh" "run_stranded_dir_sweep" \
        "Could not write the absence record '$_et' ($_detail) for $(_sd_shown "$_path") to the catalogue - the record is unchanged; the next session that finds the same change writes it again, and if the directory's situation changes first, the record as it stands still applies (an open one keeps its absence start)"
    return 1
}

# 155 - class the top-level entries of backup directory $1 by NAME AND KIND
# into three arrays the caller declares (emptied here first):
#   _sdc_periods  period folders (real directories named YYYYMMDD, YYYY-Www
#                 or YYYYMM, the test get_vm_periods makes), as bare names;
#   _sdc_own      what vmbackup itself writes at the top of a VM's folder,
#                 as 'F/<name>' (a regular file under one of the file names
#                 below) or 'D/<name>' (a real directory named checkpoints,
#                 config, tpm-state or .archives, which goes with everything
#                 inside it);
#   _sdc_foreign  every other entry, as bare names: any other name, and any
#                 entry under one of those names that is not of that kind (a
#                 symbolic link, a directory under a file's name, a file
#                 under a directory's name, any other type).
# find does all the matching: -type never follows a symbolic link, and -name
# is case-sensitive whatever shell options a sourced config file sets. This
# function only reads the class letter find printed. The names are the list
# of copilot/155 ("What vmbackup writes at the top of a VM's folder"); a
# name that is not on it is foreign.
# The list holds a COPY of every name the stranded-accumulate pass lists -
# *.data (_stranded_live_chain_test) and the nine file names and three
# directories of _stranded_list_flat_other, themselves a copy of what
# _archive_chain_files (vmbackup.sh) moves - beside .archives and the names
# only this list has (*.partial, vmconfig.copy.xml, the three marker files
# and backup.*.log); a name or directory changed in one of those is changed
# here.
# The class letters and the listing's status are compared with [ = ] and
# [ != ]: exact string comparisons, which a sourced 'shopt -s nocasematch'
# does not change (is_known_rotation_policy, modules/rotation_module.sh,
# compares the same way).
# Returns 1, with the three arrays emptied, when the listing fails or holds
# anything this function did not print, so a failed listing is never taken
# for an empty directory.
_sd_classify() {
    local _cd="${1:-}" _ce="" _cst=""
    local -a _craw=()
    _sdc_periods=(); _sdc_own=(); _sdc_foreign=()
    [[ -n "$_cd" ]] || return 1
    mapfile -d '' -t _craw < <(find "$_cd" -mindepth 1 -maxdepth 1 -regextype posix-extended \
            \( -type d \( -regex '.*/[0-9]{8}$' -o -regex '.*/[0-9]{4}-W[0-9]{2}$' \
               -o -regex '.*/[0-9]{6}$' \) -printf 'P/%f\0' \) \
            -o \( -type d \( -name 'checkpoints' -o -name 'config' -o -name 'tpm-state' \
               -o -name '.archives' \) -printf 'D/%f\0' \) \
            -o \( -type f \( -name '*.data' -o -name '*.partial' -o -name '*.data.chksum' \
               -o -name '*.qcow.json' -o -name '*.cpt' -o -name 'virtnbdbackup.*.xml' \
               -o -name 'vmconfig.virtnbdbackup.*.xml' -o -name 'vmconfig.copy.xml' \
               -o -name '*_VARS.fd' -o -name '*_VARS.fd.virtnbdbackup.*' \
               -o -name 'OVMF_CODE*.fd' -o -name 'OVMF_CODE*.fd.virtnbdbackup.*' \
               -o -name '.full-backup-month' -o -name '.agent-status' \
               -o -name '.tpm-backup-marker' -o -name 'backup.*.log' \) -printf 'F/%f\0' \) \
            -o -printf 'X/%f\0' 2>/dev/null | LC_ALL=C sort -z
        printf '=%s:%s\0' "${PIPESTATUS[0]}" "${PIPESTATUS[1]}")
    for _ce in "${_craw[@]}"; do
        if [ -n "$_cst" ]; then
            _cst="x"
            break
        fi
        if [ "${_ce:0:2}" = "P/" ] && [ -n "${_ce:2}" ]; then
            _sdc_periods+=("${_ce:2}")
        elif [ "${_ce:0:2}" = "D/" ] && [ -n "${_ce:2}" ]; then
            _sdc_own+=("$_ce")
        elif [ "${_ce:0:2}" = "F/" ] && [ -n "${_ce:2}" ]; then
            _sdc_own+=("$_ce")
        elif [ "${_ce:0:2}" = "X/" ] && [ -n "${_ce:2}" ]; then
            _sdc_foreign+=("${_ce:2}")
        elif [[ "$_ce" =~ ^=[0-9]+:[0-9]+$ ]]; then
            _cst="${_ce#=}"
        else
            _cst="x"
            break
        fi
    done
    if [ "$_cst" != "0:0" ]; then
        _sdc_periods=(); _sdc_own=(); _sdc_foreign=()
        return 1
    fi
    return 0
}

# shellcheck disable=SC2034
run_stranded_dir_sweep() {
    local _sd_mod="retention_module.sh" _sd_fn="run_stranded_dir_sweep"

    STRANDED_SWEEP_STATE=""
    STRANDED_SWEEP_REASON=""
    STRANDED_SWEEP_VM_LIST=()
    STRANDED_DIR_PATH=()
    STRANDED_DIR_PATH_SHOWN=()
    STRANDED_DIR_VM=()
    STRANDED_DIR_VM_SHOWN=()
    STRANDED_DIR_RESOLVED=()
    STRANDED_DIR_FORM=()
    STRANDED_DIR_DAYS=()
    STRANDED_DIR_DUE=()
    STRANDED_DIR_NONPERIOD=()
    STRANDED_DIR_STATUS=()
    STRANDED_DIR_OWNCLOCK=()
    STRANDED_DIR_FOREIGN=()
    STRANDED_DIR_DONE=()

    # 1) The grace setting, first, so its ERROR stands whatever the listing
    #    does. Valid only as a whole number from 1 to 999999 - at most six
    #    digits, no sign, no leading zero, no space; '' is not "unset".
    local _sd_graw="${RETENTION_ORPHAN_DIR_GRACE_DAYS-7}" _sd_gshown="" _sd_grace=0 _sd_gok=false
    _sd_gshown=$(_sd_shown "$_sd_graw")
    if [[ "$_sd_graw" =~ ^[1-9][0-9]{0,5}$ ]]; then
        _sd_gok=true
        _sd_grace="$_sd_graw"
    else
        log_error "$_sd_mod" "$_sd_fn" \
            "RETENTION_ORPHAN_DIR_GRACE_DAYS='${_sd_gshown}' is invalid (it must be a whole number from 1 to 999999) - no backup directory whose VM has left libvirt is counted down or deleted this session"
    fi

    # 2) The VM list: this sweep's own listing, exit status observed.
    local _sd_out="" _sd_rc=0 _sd_n="" _sd_tok=""
    local -a _sd_names=()
    local -A _sd_present=()
    _sd_out=$(lv_list_all_domains)
    _sd_rc=$?
    if [[ $_sd_rc -ne 0 ]]; then
        STRANDED_SWEEP_REASON="the libvirt domain listing (virsh list --all --name) exited with status $_sd_rc"
    else
        while IFS= read -r _sd_n; do
            [[ -n "$_sd_n" ]] && _sd_names+=("$_sd_n")
        done <<< "$_sd_out"
        [[ ${#_sd_names[@]} -gt 0 ]] \
            || STRANDED_SWEEP_REASON="the libvirt domain listing (virsh list --all --name) listed no VM"
        for _sd_n in "${_sd_names[@]}"; do
            if ! _sd_tok=$(vm_fs_name "$_sd_n" 2>/dev/null) || [[ -z "$_sd_tok" ]]; then
                STRANDED_SWEEP_REASON="vm_fs_name could not encode the VM name '$(_sd_shown "$_sd_n")'"
                break
            fi
            _sd_present["$_sd_tok"]=1
            _sd_tok=$(vm_fs_name_legacy "$_sd_n")
            [[ -n "$_sd_tok" ]] && _sd_present["$_sd_tok"]=1
        done
    fi
    if [[ -n "$STRANDED_SWEEP_REASON" ]]; then
        STRANDED_SWEEP_STATE="unusable"
        log_warn "$_sd_mod" "$_sd_fn" \
            "Backup directories not checked against libvirt this session: ${STRANDED_SWEEP_REASON} - none is reported as missing its VM and no absence record changes"
        return 0
    fi
    STRANDED_SWEEP_STATE="checked"
    STRANDED_SWEEP_VM_LIST=("${_sd_names[@]}")

    # 3) Orphan retention must be enabled - RETENTION_ORPHAN_ENABLED, the
    #    switch that turns this reclaim off. RETENTION_ORPHAN_MIN_AGE_DAYS and
    #    RETENTION_ORPHAN_MAX_AGE_DAYS are not read: the grace period alone
    #    decides when a directory is due and which folders go.
    local _sd_oreason=""
    if [[ "${RETENTION_ORPHAN_ENABLED:-true}" != "true" ]]; then
        _sd_oreason="orphan retention is disabled (RETENTION_ORPHAN_ENABLED='$(_sd_shown "${RETENTION_ORPHAN_ENABLED:-}")')"
    fi

    # 4) The catalogue - read here; written only in a real session.
    local _sd_db="${SQLITE_DB_PATH:-}" _sd_cat="ok"
    if [[ "${SQLITE_MODULE_AVAILABLE:-0}" != "1" || -z "$_sd_db" || ! -f "$_sd_db" ]] \
        || ! declare -F sqlite_get_open_backup_dir_records >/dev/null 2>&1 \
        || ! declare -F sqlite_get_backup_vm_names_in_dir >/dev/null 2>&1 \
        || ! declare -F sqlite_get_all_backup_vm_names >/dev/null 2>&1; then
        _sd_cat="unavailable"
    fi
    local -A _sd_ostart=() _sd_ovm=() _sd_oscope=()
    local _sd_recs="" _sd_line="" _sd_hp="" _sd_hv="" _sd_ts="" _sd_p="" _sd_v=""
    # 155: an absence record this version opens carries _sd_mark in applied_to
    # (the baseline writes '' there). A record whose applied_to is anything
    # else was opened by an earlier version. The timestamp stays the last
    # field, so a '|' inside it still fails the time check below.
    local _sd_hs="" _sd_sc="" _sd_mark="own_entries"
    if [[ "$_sd_cat" == "ok" ]]; then
        if _sd_recs=$(sqlite_get_open_backup_dir_records "$_sd_db"); then
            while IFS= read -r _sd_line; do
                [[ -n "$_sd_line" ]] || continue
                IFS='|' read -r _sd_hp _sd_hv _sd_hs _sd_ts <<< "$_sd_line"
                if ! _sd_p=$(_sd_unhex "$_sd_hp") || ! _sd_v=$(_sd_unhex "$_sd_hv") \
                    || ! _sd_sc=$(_sd_unhex "$_sd_hs"); then
                    _sd_cat="readfail"
                    break
                fi
                _sd_p="${_sd_p%x}"
                _sd_v="${_sd_v%x}"
                _sd_sc="${_sd_sc%x}"
                [[ -n "$_sd_p" ]] || continue
                _sd_ostart["$_sd_p"]="$_sd_ts"
                _sd_ovm["$_sd_p"]="$_sd_v"
                _sd_oscope["$_sd_p"]="$_sd_sc"
            done <<< "$_sd_recs"
        else
            _sd_cat="readfail"
        fi
    fi
    #    NOW: the clock, read once. A value that is not a plain count of
    #    seconds gives no directory a day count.
    local _sd_now=""
    _sd_now=$(date +%s 2>/dev/null)
    [[ "$_sd_now" =~ ^[0-9]{1,12}$ ]] || _sd_now=""

    # 5) The directories directly under BACKUP_PATH, in byte order: not
    #    symbolic links (find does not follow them), not lost+found, not the
    #    product's own _state, _archive and __HOST_CONFIG__. find's and
    #    sort's statuses ride in a last 'R' record, so an incomplete listing
    #    of BACKUP_PATH is known.
    local -a _sd_dirs=()
    local _sd_rec="" _sd_erc=""
    while IFS= read -r -d '' _sd_rec; do
        case "$_sd_rec" in
            D?*) _sd_dirs+=("${_sd_rec#D}") ;;
            R*)  _sd_erc="${_sd_rec#R}" ;;
        esac
    done < <(find "$BACKUP_PATH" -mindepth 1 -maxdepth 1 -type d ! -name 'lost+found' \
                 ! -name '_state' ! -name '_archive' ! -name '__HOST_CONFIG__' \
                 -printf 'D%f\0' 2>/dev/null | LC_ALL=C sort -z
             printf 'R%s:%s\0' "${PIPESTATUS[0]}" "${PIPESTATUS[1]}")
    if [[ "$_sd_erc" != "0:0" ]]; then
        log_warn "$_sd_mod" "$_sd_fn" \
            "Could not list $(_sd_shown "$BACKUP_PATH") completely (find:sort status '${_sd_erc}') - a directory it missed is not reported, and no absence record is closed as gone"
    fi

    # 5b) The catalogue's VM names (the whole vm_backups name set), each
    #     mapped through vm_fs_name and vm_fs_name_legacy: directory name ->
    #     how many distinct names map to it, and the name (meaningful when
    #     exactly one does). Read once, and only when a listed directory needs
    #     it: one whose name begins with '_' or '.' (the candidates are known
    #     in full only with it, and its candidacy rests on it unless a listed
    #     VM maps to it) or one no listed VM maps to (its VM name when no
    #     backup record lies inside it). Never compared with directory names
    #     as strings.
    local -A _sd_cmapn=() _sd_cmapv=()
    local _sd_cstate="" _sd_cwhy="" _sd_cencfail="" _sd_call="" _sd_lt="" _sd_cn=0
    local _sd_name="" _sd_h="" _sd_c="" _sd_need=false _sd_dotted=false
    for _sd_name in "${_sd_dirs[@]}"; do
        if [[ "$_sd_name" == [_.]* ]]; then
            _sd_dotted=true
            _sd_need=true
        elif [[ -z "${_sd_present[$_sd_name]+x}" ]]; then
            _sd_need=true
        fi
    done
    if [[ "$_sd_need" == true ]]; then
        if [[ "$_sd_cat" == "unavailable" ]]; then
            _sd_cstate="unavailable"
        elif _sd_call=$(sqlite_get_all_backup_vm_names "$_sd_db"); then
            _sd_cstate="ok"
            while IFS= read -r _sd_h; do
                [[ -n "$_sd_h" ]] || continue
                if [[ "$_sd_h" != x* ]] || ! _sd_c=$(_sd_unhex "${_sd_h#x}"); then
                    _sd_cstate="readfail"
                    break
                fi
                _sd_c="${_sd_c%x}"
                [[ -n "$_sd_c" ]] || continue
                if ! _sd_tok=$(vm_fs_name "$_sd_c" 2>/dev/null) || [[ -z "$_sd_tok" ]]; then
                    [[ -n "$_sd_cencfail" ]] || _sd_cencfail="$_sd_c"
                    _sd_tok=""
                fi
                _sd_lt=$(vm_fs_name_legacy "$_sd_c")
                if [[ -n "$_sd_tok" ]]; then
                    _sd_cn="${_sd_cmapn[$_sd_tok]:-0}"
                    _sd_cmapn["$_sd_tok"]=$(( _sd_cn + 1 ))
                    _sd_cmapv["$_sd_tok"]="$_sd_c"
                fi
                if [[ -n "$_sd_lt" && "$_sd_lt" != "$_sd_tok" ]]; then
                    _sd_cn="${_sd_cmapn[$_sd_lt]:-0}"
                    _sd_cmapn["$_sd_lt"]=$(( _sd_cn + 1 ))
                    _sd_cmapv["$_sd_lt"]="$_sd_c"
                fi
            done <<< "$_sd_call"
        else
            _sd_cstate="readfail"
        fi
    fi
    case "$_sd_cstate" in
        unavailable) _sd_cwhy="the catalogue is unavailable" ;;
        readfail)    _sd_cwhy="the catalogue's VM names could not be read" ;;
        ok)          [[ -z "$_sd_cencfail" ]] \
                         || _sd_cwhy="vm_fs_name could not encode the catalogue's VM name '$(_sd_shown "$_sd_cencfail")'" ;;
    esac

    #     The candidates are KNOWN IN FULL only when BACKUP_PATH was listed
    #     completely and, if a '_' or '.' directory was listed, every VM name
    #     of the catalogue was read and encoded. Only then is an open record
    #     whose path is no longer a candidate closed as gone (step 7).
    local _sd_full=false
    if [[ "$_sd_erc" == "0:0" ]]; then
        if [[ "$_sd_dotted" != true || ( "$_sd_cstate" == "ok" && -z "$_sd_cencfail" ) ]]; then
            _sd_full=true
        else
            log_warn "$_sd_mod" "$_sd_fn" \
                "Not every VM name in the catalogue could be read and encoded (${_sd_cwhy}) - a directory whose name begins with '_' or '.' is checked this session only when a listed VM, or a VM name read from the catalogue, maps to it, and no absence record is closed as gone"
        fi
    fi

    # 6) Each directory.
    local -A _sd_seen=()
    local -a _sd_hl=() _sd_periods=() _sd_reasons=()
    local _sd_path="" _sd_vm="" _sd_res=false _sd_form="none" _sd_uwhy="" _sd_rf=false
    local _sd_hex="" _sd_cand=false _sd_ncand=0 _sd_nundec=0
    local _sd_praw="" _sd_prc=0 _sd_preason=""
    local _sd_se="" _sd_open=false _sd_tsbad=false
    local _sd_tre='^[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}$'
    local _sd_lsok=true _sd_np=false _sd_any=false _sd_off=false _sd_fnote="" _sd_fl=""
    local _sd_mine=false _sd_restart=false
    local -a _sdc_periods=() _sdc_own=() _sdc_foreign=()
    local _sd_dueat=0 _sd_rem=0 _sd_ddate=""
    local _sd_days="" _sd_due=false _sd_status="" _sd_k=0 _sd_ndue=0 _sd_dw=""
    local _sd_pshown="" _sd_vshown=""
    for _sd_name in "${_sd_dirs[@]}"; do
        _sd_path="${BACKUP_PATH}${_sd_name}"

        # A directory whose name begins with '_' or '.' is a candidate when a
        # LISTED VM maps to it through the encoders (it is then PRESENT,
        # whatever the catalogue can say), or when a VM name of the
        # catalogue's backup records does; one neither maps to is left alone.
        # When the catalogue's name set could not be read or fully encoded, a
        # name among the rows lying inside it still decides it; otherwise it
        # stays undecided and is left alone this session, with a WARN naming
        # it.
        if [[ "$_sd_name" == [_.]* ]]; then
            _sd_cand=false
            if [[ -n "${_sd_present[$_sd_name]+x}" ]]; then
                _sd_cand=true
            elif [[ "$_sd_cstate" == "ok" && "${_sd_cmapn[$_sd_name]:-0}" -gt 0 ]]; then
                _sd_cand=true
            elif [[ "$_sd_cstate" == "ok" && -z "$_sd_cencfail" ]]; then
                continue
            elif [[ "$_sd_cstate" != "unavailable" ]] \
                && _sd_hex=$(sqlite_get_backup_vm_names_in_dir "$_sd_db" "$_sd_path"); then
                while IFS= read -r _sd_h; do
                    [[ "$_sd_h" == x?* ]] || continue
                    _sd_c=$(_sd_unhex "${_sd_h#x}") || continue
                    if _sd_maps_to "${_sd_c%x}" "$_sd_name" >/dev/null; then
                        _sd_cand=true
                        break
                    fi
                done <<< "$_sd_hex"
            fi
            if [[ "$_sd_cand" != true ]]; then
                _sd_nundec=$(( _sd_nundec + 1 ))
                log_warn "$_sd_mod" "$_sd_fn" \
                    "Could not tell whether $(_sd_shown "$_sd_path") is a VM's backup directory (its name begins with '_' or '.', no listed VM maps to it, and ${_sd_cwhy}) - it is left alone this session"
                continue
            fi
        fi
        _sd_ncand=$(( _sd_ncand + 1 ))
        _sd_seen["$_sd_path"]=1

        if [[ -n "${_sd_present[$_sd_name]+x}" ]]; then
            # PRESENT - a listed VM's directory: close an open record.
            if [[ "$_sd_cat" == "ok" && -n "${_sd_ostart[$_sd_path]+x}" ]]; then
                _sd_record "backup_dir_cleared" "$_sd_path" "${_sd_ovm[$_sd_path]}" "vm_present"
            fi
            continue
        fi

        # STRANDED. (a) Its VM name, from the catalogue's backup records.
        _sd_vm="$_sd_name"; _sd_res=false; _sd_form="none"; _sd_uwhy=""; _sd_rf=false
        if [[ "$_sd_cat" == "unavailable" ]]; then
            _sd_uwhy="it is read from the catalogue, which is unavailable"
        elif ! _sd_hex=$(sqlite_get_backup_vm_names_in_dir "$_sd_db" "$_sd_path"); then
            _sd_rf=true
            _sd_uwhy="its backup records could not be read"
        else
            _sd_hl=()
            while IFS= read -r _sd_h; do
                [[ -n "$_sd_h" ]] && _sd_hl+=("$_sd_h")
            done <<< "$_sd_hex"
            if [[ ${#_sd_hl[@]} -gt 1 ]]; then
                _sd_uwhy="its backup records in the catalogue name more than one VM"
            elif [[ ${#_sd_hl[@]} -eq 0 ]]; then
                # No row inside it (a tree moved from another BACKUP_PATH, or
                # a folder MIG-01 renamed without rewriting its rows): the one
                # catalogue name the encoders map to it (step 5b), whatever
                # its rows' paths. Every token and legacy slug maps to itself,
                # so the directory's own name serves only when no catalogue
                # name does.
                _sd_cn="${_sd_cmapn[$_sd_name]:-0}"
                if [[ "$_sd_cstate" != "ok" ]]; then
                    _sd_rf=true
                    _sd_uwhy="the catalogue's VM names could not be read"
                elif [[ -n "$_sd_cencfail" ]]; then
                    _sd_uwhy="vm_fs_name could not encode the catalogue's VM name '$(_sd_shown "$_sd_cencfail")', whose directory this may be"
                elif (( _sd_cn > 1 )); then
                    _sd_uwhy="${_sd_cn} VM names in the catalogue map to it through vm_fs_name or its legacy slug"
                elif (( _sd_cn == 1 )); then
                    _sd_c="${_sd_cmapv[$_sd_name]}"
                    if _sd_form=$(_sd_maps_to "$_sd_c" "$_sd_name"); then
                        _sd_vm="$_sd_c"
                        _sd_res=true
                    else
                        _sd_form="none"
                        _sd_uwhy="the catalogue's VM name '$(_sd_shown "$_sd_c")' did not map to it again"
                    fi
                elif _sd_form=$(_sd_maps_to "$_sd_name" "$_sd_name"); then
                    _sd_res=true
                else
                    _sd_form="none"
                    _sd_uwhy="no VM name in the catalogue maps to it, and vm_fs_name does not map the directory's own name to it"
                fi
            elif [[ "${_sd_hl[0]}" != x* ]] || ! _sd_c=$(_sd_unhex "${_sd_hl[0]#x}"); then
                _sd_rf=true
                _sd_uwhy="its backup records could not be read"
            else
                _sd_c="${_sd_c%x}"
                if _sd_form=$(_sd_maps_to "$_sd_c" "$_sd_name"); then
                    _sd_vm="$_sd_c"
                    _sd_res=true
                else
                    _sd_form="none"
                    _sd_uwhy="its backup records name the VM '$(_sd_shown "$_sd_c")', whose directory is not this one"
                fi
            fi
        fi

        # (b) The rotation policy configured for that name must be one the
        #     orphan tier accepts (the 148 refusal that tier and its removal
        #     path apply), or the reclaim, which goes through it, is refused.
        _sd_preason=""
        if [[ "$_sd_res" == true ]]; then
            if declare -F vm_configured_policy_is_known >/dev/null 2>&1 \
                && declare -F _v3_refusal_phrase >/dev/null 2>&1; then
                _sd_praw=$(vm_configured_policy_is_known "$_sd_vm"; _v3_prc=$?; printf x; exit "$_v3_prc")
                _sd_prc=$?
                _sd_praw="${_sd_praw%x}"
                if [[ $_sd_prc -ne 0 ]]; then
                    _sd_preason="the configured rotation policy for its VM name is not recognised ($(_v3_refusal_phrase "$_sd_prc" "$_sd_praw"))"
                fi
            else
                _sd_preason="the configured rotation policy for its VM name is not recognised (rotation policy validation is unavailable)"
            fi
        fi

        # (c) Its absence start S, from its absence record only; NOW when it
        #     has no open record (it counts from tonight) - and, set in (d2),
        #     when an earlier version's record is not continued. Nothing is
        #     written here: whether a record opens, stays or closes depends on
        #     the day count, decided in (f), and is written in (g).
        _sd_se=""; _sd_open=false; _sd_tsbad=false
        if [[ "$_sd_cat" == "ok" ]]; then
            if [[ -n "${_sd_ostart[$_sd_path]+x}" ]]; then
                _sd_open=true
                _sd_ts="${_sd_ostart[$_sd_path]}"
                if [[ ! "$_sd_ts" =~ $_sd_tre ]] \
                    || ! _sd_se=$(date -u -d "${_sd_ts} UTC" +%s 2>/dev/null) \
                    || [[ ! "$_sd_se" =~ ^[0-9]{1,12}$ ]]; then
                    # An absence start that cannot be read as a time: no day
                    # count ("a catalogue read failed"), so (g) closes the
                    # record and a later count starts afresh from G.
                    _sd_se=""
                    _sd_tsbad=true
                    _sd_rf=true
                fi
            else
                _sd_se="$_sd_now"
            fi
        fi

        # (d) Its contents, its own top-level entries only, in three classes
        #     (_sd_classify): period folders (real directories named YYYYMMDD,
        #     YYYY-Www or YYYYMM, as get_vm_periods lists them), what vmbackup
        #     itself writes at the top of a VM's folder, and every other entry
        #     (what vmbackup did not write). _sd_any: it holds anything but
        #     period folders. A listing that fails means its contents could
        #     not be listed.
        _sd_periods=(); _sd_np=false; _sd_lsok=true; _sd_any=false
        if _sd_classify "$_sd_path"; then
            _sd_periods=("${_sdc_periods[@]}")
            (( ${#_sdc_own[@]} + ${#_sdc_foreign[@]} > 0 )) && _sd_any=true
        else
            _sd_lsok=false
        fi

        # (d2) 155 - whose countdown it is. _sd_mine: its open record was
        #      opened by a version that counts what vmbackup wrote at the top
        #      of the directory. An open record of an earlier version on a
        #      directory that holds any such entry is not continued: the
        #      count starts afresh from NOW (it shows G and is not due), and
        #      (g) writes this version's record over it. A dry run writes
        #      nothing and shows the same G. A directory holding none of
        #      vmbackup's own entries keeps its record's start, whoever
        #      opened it.
        _sd_mine=false; _sd_restart=false
        if [[ "$_sd_open" == true ]] && [ "${_sd_oscope[$_sd_path]:-}" = "$_sd_mark" ]; then
            _sd_mine=true
        fi
        if [[ "$_sd_open" == true && "$_sd_mine" != true && "$_sd_tsbad" != true \
              && "$_sd_lsok" == true && ${#_sdc_own[@]} -gt 0 ]]; then
            _sd_restart=true
            _sd_se="$_sd_now"
        fi

        # (e) Why it gets no day count, if it does not.
        _sd_reasons=()
        [[ "$_sd_gok" == true ]] \
            || _sd_reasons+=("RETENTION_ORPHAN_DIR_GRACE_DAYS='${_sd_gshown}' is invalid (it must be a whole number from 1 to 999999)")
        [[ -z "$_sd_oreason" ]] || _sd_reasons+=("$_sd_oreason")
        [[ -z "$_sd_preason" ]] || _sd_reasons+=("$_sd_preason")
        if [[ "$_sd_cat" == "unavailable" ]]; then
            _sd_reasons+=("the catalogue is unavailable")
        elif [[ "$_sd_cat" == "readfail" || "$_sd_rf" == true ]]; then
            if [[ "$_sd_tsbad" == true ]]; then
                _sd_reasons+=("a catalogue read failed (its absence start cannot be read as a time)")
            else
                _sd_reasons+=("a catalogue read failed")
            fi
        fi
        [[ "$_sd_res" == true ]] || _sd_reasons+=("its VM name is unresolved (${_sd_uwhy})")
        [[ -n "$_sd_now" ]] || _sd_reasons+=("the current time could not be read")
        # 155: with the countdown switched off for the session (the grace
        # period invalid, or orphan retention disabled) nothing is counted or
        # removed, and a directory is described as before 155: by its period
        # folders and "the rest". Otherwise only what vmbackup did not write
        # is uncounted: _sd_fnote says so on the directory's line, and a
        # directory that holds nothing else gets no day count.
        _sd_off=false; _sd_fnote=""
        [[ "$_sd_gok" == true && -z "$_sd_oreason" ]] || _sd_off=true
        if [[ "$_sd_lsok" != true ]]; then
            _sd_reasons+=("its contents could not be listed")
        elif [[ "$_sd_off" == true ]]; then
            _sd_np="$_sd_any"
            if [[ ${#_sd_periods[@]} -eq 0 && "$_sd_np" == true ]]; then
                _sd_reasons+=("it holds only non-period content")
            fi
        elif [[ ${#_sdc_foreign[@]} -gt 0 ]]; then
            if [[ ${#_sdc_foreign[@]} -eq 1 ]]; then
                _sd_fnote="; content vmbackup did not write (1 top-level entry) is not deleted automatically"
            else
                _sd_fnote="; content vmbackup did not write (${#_sdc_foreign[@]} top-level entries) is not deleted automatically"
            fi
            if (( ${#_sd_periods[@]} + ${#_sdc_own[@]} == 0 )); then
                _sd_reasons+=("it holds only content vmbackup did not write")
            fi
        fi

        # (f) The count (THE COUNT above), only when nothing stands in its
        #     way: its days remaining, whether it is DUE, and its due date.
        _sd_days=""; _sd_due=false; _sd_ddate=""
        if [[ ${#_sd_reasons[@]} -eq 0 ]]; then
            _sd_dueat=$(( _sd_se + _sd_grace * 86400 ))
            _sd_rem=$(( _sd_dueat - _sd_now ))
            if ! _sd_ddate=$(date -d "@${_sd_dueat}" +%F 2>/dev/null) \
                || [[ ! "$_sd_ddate" =~ ^[0-9]{4,}-[0-9]{2}-[0-9]{2}$ ]]; then
                _sd_ddate=""
                _sd_reasons+=("the date its backups can first be deleted could not be computed")
            elif (( _sd_rem > 0 )); then
                # floor((due - NOW) / 86400) == G - ceil((NOW - S) / 86400)
                _sd_days=$(( _sd_rem / 86400 ))
            else
                # NOW has reached the due instant: floor((NOW - S) / 86400) >= G.
                _sd_days=0
                _sd_due=true
                _sd_ndue=$(( _sd_ndue + 1 ))
            fi
        fi

        # (g) The clock: its absence record is its countdown, open only while
        #     it gets a day count. Written only now the count is decided, and
        #     only with the catalogue and its open records read (_sd_record
        #     returns at once in a dry run):
        #       a count, no open record  -> open one, with this version's mark
        #                                   (it counted from NOW, so this
        #                                   session shows G, not due);
        #       a count, an open record  -> nothing (its start is unchanged) -
        #                                   unless (d2) started the count
        #                                   afresh: then this version's
        #                                   record is written over it, as
        #                                   when it had none;
        #       no count, an open record -> close it ('not_counted'), so a
        #                                   count that resumes later restarts
        #                                   from G instead of showing 0 (a
        #                                   close that cannot be written keeps
        #                                   the old start: see the banner);
        #       no count, no open record -> nothing.
        if [[ "$_sd_cat" == "ok" ]]; then
            if [[ -n "$_sd_days" && ( "$_sd_open" != true || "$_sd_restart" == true ) ]]; then
                _sd_record "backup_dir_absent" "$_sd_path" "$_sd_vm" "not_in_libvirt" "$_sd_mark"
            elif [[ -z "$_sd_days" && "$_sd_open" == true ]]; then
                _sd_record "backup_dir_cleared" "$_sd_path" "${_sd_ovm[$_sd_path]}" "not_counted"
            fi
        fi

        # (h) Its one line, and its results. Under RETENTION_ORPHAN_DRY_RUN=true the
        #     reclaim only previews (run_retention_for_unbacked_vm, _sd_reclaim_one),
        #     so the countdown says the backups would be deleted (operator,
        #     2026-10-04: word it as a preview while the setting is on).
        if [[ -n "$_sd_days" ]]; then
            _sd_dw="are deleted"
            [[ "${RETENTION_ORPHAN_DRY_RUN:-false}" == "true" ]] && _sd_dw="would be deleted"
            if [[ "$_sd_days" == "1" ]]; then
                _sd_status="1 day remaining until its backups ${_sd_dw} (on or after ${_sd_ddate})"
            else
                _sd_status="${_sd_days} days remaining until its backups ${_sd_dw} (on or after ${_sd_ddate})"
            fi
            [[ "${RETENTION_ORPHAN_DRY_RUN:-false}" == "true" ]] \
                && _sd_status+=" - preview only: RETENTION_ORPHAN_DRY_RUN=true"
        else
            _sd_status="will not be deleted automatically - ${_sd_reasons[0]}"
            for (( _sd_k = 1; _sd_k < ${#_sd_reasons[@]}; _sd_k++ )); do
                _sd_status+="; ${_sd_reasons[_sd_k]}"
            done
        fi
        [[ "$_sd_np" == true ]] \
            && _sd_status+="; its non-period content (anything other than period folders) is not deleted automatically"
        [[ -n "$_sd_fnote" ]] && _sd_status+="$_sd_fnote"

        _sd_pshown=$(_sd_shown "$_sd_path")
        _sd_vshown=$(_sd_shown "$_sd_vm")
        log_warn "$_sd_mod" "$_sd_fn" \
            "Backup directory ${_sd_pshown} belongs to a VM that is not in libvirt (VM '${_sd_vshown}'): ${_sd_status}"
        # 155: two INFO notes beside that line - a countdown started afresh,
        # and which entries are not vmbackup's (the line gives their number).
        if [[ "$_sd_restart" == true && -n "$_sd_days" ]]; then
            if is_dry_run; then
                log_info "$_sd_mod" "$_sd_fn" \
                    "[DRY RUN] Backup directory ${_sd_pshown}: a real run would start its countdown afresh from the full grace period of ${_sd_grace} day(s), because its absence record was opened by an earlier vmbackup version, which counted period folders only; nothing in it is removed before the new date"
            else
                log_info "$_sd_mod" "$_sd_fn" \
                    "Backup directory ${_sd_pshown}: its countdown starts afresh from the full grace period of ${_sd_grace} day(s), because its absence record was opened by an earlier vmbackup version, which counted period folders only; nothing in it is removed before the new date"
            fi
        fi
        if [[ -n "$_sd_fnote" ]]; then
            _sd_fl=""
            for (( _sd_k = 0; _sd_k < ${#_sdc_foreign[@]} && _sd_k < 5; _sd_k++ )); do
                _sd_fl+="${_sd_fl:+, }'$(_sd_shown "${_sdc_foreign[_sd_k]}")'"
            done
            (( ${#_sdc_foreign[@]} > 5 )) && _sd_fl+=", ..."
            log_info "$_sd_mod" "$_sd_fn" \
                "Backup directory ${_sd_pshown} holds ${#_sdc_foreign[@]} top-level entr(ies) that vmbackup did not write; they stay as they are: ${_sd_fl}"
        fi
        STRANDED_DIR_PATH+=("$_sd_path")
        STRANDED_DIR_PATH_SHOWN+=("$_sd_pshown")
        STRANDED_DIR_VM+=("$_sd_vm")
        STRANDED_DIR_VM_SHOWN+=("$_sd_vshown")
        STRANDED_DIR_RESOLVED+=("$_sd_res")
        STRANDED_DIR_FORM+=("$_sd_form")
        STRANDED_DIR_DAYS+=("$_sd_days")
        STRANDED_DIR_DUE+=("$_sd_due")
        STRANDED_DIR_NONPERIOD+=("$_sd_any")
        STRANDED_DIR_FOREIGN+=("${_sd_fnote#; }")
        STRANDED_DIR_STATUS+=("$_sd_status")
        STRANDED_DIR_OWNCLOCK+=("$_sd_mine")
    done

    # 7) An open record whose path is no longer a candidate directory - only
    #    when the candidates are known in full (a path the listing missed, or
    #    a '_' or '.' directory left undecided, may still be one).
    if [[ "$_sd_cat" == "ok" && "$_sd_full" == true ]]; then
        for _sd_p in "${!_sd_ostart[@]}"; do
            [[ -n "${_sd_seen[$_sd_p]+x}" ]] && continue
            _sd_record "backup_dir_cleared" "$_sd_p" "${_sd_ovm[$_sd_p]}" "dir_gone"
        done
    fi

    log_info "$_sd_mod" "$_sd_fn" \
        "Stranded backup directory check: ${_sd_ncand} candidate director(ies) under $(_sd_shown "$BACKUP_PATH") (${_sd_nundec} left undecided), ${#_sd_names[@]} VM(s) listed by libvirt, ${#STRANDED_DIR_PATH[@]} stranded, ${_sd_ndue} due"
    return 0
}

#################################################################################
# RECLAIMING A DUE STRANDED BACKUP DIRECTORY (145/R1)
#
# run_stranded_dir_reclaim runs straight after run_stranded_dir_sweep in the
# same FULL session (vmbackup.sh main: --run without --vm, real or --dry-run)
# and acts only on what that sweep found: nothing at all unless
# STRANDED_SWEEP_STATE is 'checked' (its libvirt listing was usable), and then
# only on each stranded directory it marked DUE (STRANDED_DIR_DUE[i] 'true':
# its VM name resolved, and its VM absent from libvirt for the whole grace
# period, RETENTION_ORPHAN_DIR_GRACE_DAYS). The grace period alone decides:
# RETENTION_ORPHAN_MIN_AGE_DAYS, RETENTION_ORPHAN_MAX_AGE_DAYS and the age of
# any folder play no part. For each such directory, in order:
#   1. it is checked again: still "${BACKUP_PATH}<name>", a real directory
#      (not a symbolic link), not '.', '..', lost+found or the product's own
#      _state, _archive or __HOST_CONFIG__, and its VM name still maps to it
#      through vm_fs_name / vm_fs_name_legacy in the form the sweep recorded.
#      A name beginning with '_' or '.' is reclaimed like any other: the sweep
#      reports such a directory only when a VM name of the catalogue's backup
#      records maps to it - one of the whole name set or, when that cannot be
#      read, one of the rows lying inside it ('[gone] db' ->
#      '_gone__db-<hash>'; a VM named '_x' or '.x');
#   2. the per-VM lock (lib/vm_lock.sh - the lock vmbackup, vmrestore and
#      --prune take) of its VM name is taken, and of the directory's own name
#      when vm_fs_name differs between the two (a legacy-slug directory); a
#      dry run only reads them. Each is taken, read and released by its
#      vm_fs_name token, computed once here and checked to be its own
#      vm_fs_name - as vmrestore takes and releases its lock - so no later
#      lock step hashes a name again, and a hash that fails later cannot
#      leave a lock held. Then the per-VM lock of ANY VM whose legacy slug is
#      the directory's name - the lock file vmbackup-<directory name>-<hash>.lock,
#      which vmrestore holds while it restores such a VM by its real name and
#      reads this directory through its legacy fallback, even where the
#      catalogue no longer records that name - is read (it cannot be taken:
#      that VM's real name is unknown here). A live holder of any of them: the
#      directory is skipped this session - never waited for;
#   3. libvirt is listed again with the locks held: the listing must be usable
#      as the sweep's had to be (virsh exited 0 and named at least one VM),
#      vm_fs_name and vm_fs_name_legacy must encode every listed name, and no
#      listed VM may map to the directory - each name is encoded once and
#      compared with the directory's name only through those two results -
#      otherwise it is skipped;
#   4. run_retention_for_unbacked_vm <VM name> orphan_dir <directory>: the stub
#      cleanup, then the orphan tier over EVERY period folder in the directory,
#      whatever its format or age and whatever policy is configured for the
#      name. Every period folder goes unless its protection flag holds it
#      (read fail-closed) or _is_safe_to_remove rejects it; nothing goes when
#      orphan retention is disabled or the configured policy is not
#      recognised. Keep-last does not apply: the VM is gone, so there is no
#      live backup for it to protect. This step touches nothing but period
#      folders: the stranded-accumulate pass does not run for this trigger.
#      Under RETENTION_ORPHAN_DRY_RUN='true' the orphan tier only previews
#      (the stub cleanup, which follows the global dry run, still removes);
#  4b. 155 - _sd_reclaim_own, in the same session and under the same locks,
#      and only when the countdown that ran out is one a version with 155
#      started (STRANDED_DIR_OWNCLOCK[i] 'true'): what vmbackup itself wrote
#      at the directory's top level goes too - the entries _sd_classify
#      classes as vmbackup's own, listed again here. The protection flag of
#      the VM's 'accumulate' chain is read first, fail-closed: a protected
#      chain, or a flag that cannot be read, keeps them all, and so does a
#      listing that fails (the directory's, or that of the archived chains
#      in its .archives). A removal that fails logs an ERROR and ends the
#      step: the directory stays with its record open, and the next full
#      session takes up the rest without a new grace period. Whatever
#      vmbackup did not write is neither removed, changed nor followed.
#      Records: a retention_events row (target_type orphan_dir_entries) and
#      a file_operations row for what was removed, a chain_deleted event for
#      each archived chain removed whole, and the VM's 'accumulate'
#      chain_health row marked deleted by the pass that removes the last of
#      these entries (the headers of _sd_reclaim_own and _sd_top_chain_gone
#      have the detail). A dry run and RETENTION_ORPHAN_DRY_RUN='true'
#      preview the step in one line and remove none of it;
#   5. in a real run without RETENTION_ORPHAN_DRY_RUN='true', when nothing is
#      left in it: its absence record is closed FIRST ('backup_dir_cleared',
#      detail 'reclaimed'), and the directory itself is removed only once
#      that row is written - so content that lands at that path later (a
#      directory re-created there, or one refilled after a removal that
#      failed) starts a new clock instead of inheriting the old absence
#      start. A row that cannot be written keeps the directory, empty, with
#      its record open; a removal that fails after the row leaves it, empty,
#      with its record closed, and the next session counts it afresh from the
#      full grace period. Under that setting, as in a dry run, an empty
#      directory is only named ("[DRY RUN] Would remove backup directory")
#      and kept with its record open, so it stays due and is previewed again
#      each session until the setting is turned off;
#   6. the locks taken are released, by the same tokens they were taken by.
# It never changes the session's exit code or final status; a removal that
# fails is logged at ERROR by the step that failed.
# 156: in a real run without RETENTION_ORPHAN_DRY_RUN='true', once it has
# finished with each such directory, run_stranded_dir_reclaim records for the
# email report what it did with it (STRANDED_DIR_DONE[i], _sd_done_record):
# removed, not cleaned up, kept, or partly removed and kept, with the reasons
# the log gave - the steps above note them (_SD_DONE_*) beside their log
# lines. A dry run and RETENTION_ORPHAN_DRY_RUN='true' record none of this.
#################################################################################

# Stub folders the stub cleanup removed - or, in a dry run, would remove - in
# the directory being reclaimed with trigger orphan_dir. The orphan tier does
# not judge them again, so a dry run names exactly what a real run removes.
# run_retention_for_unbacked_vm resets it around each such directory.
declare -ga _ORPHAN_DIR_STUBS=()

# 156: what the reclaim did with the ONE directory _sd_reclaim_one is working
# on, for the email report. _sd_reclaim_one empties these when it starts on a
# directory; the steps it runs for it fill them beside the log lines whose
# reasons they carry (_sd_reclaim_one, _sd_reclaim_own and, for trigger
# orphan_dir, run_retention_for_unbacked_vm, _remove_empty_period_dirs and
# run_orphan_retention_for_vm, which takes _remove_orphan_period's reason
# through its $9). _sd_done_record reads them, and _sd_done_why reads
# _SD_DONE_WHY too, to note each reason once.
#   _SD_DONE_RM       'true' once something was removed from the directory:
#                     a period folder, one of vmbackup's own top-level
#                     entries, or the directory itself
#   _SD_DONE_REFUSED  'true' when a step refused the directory as a whole
#   _SD_DONE_WHY      each distinct reason the log gave for what it skipped,
#                     kept or could not remove, in the order logged
declare -g  _SD_DONE_RM=""
declare -g  _SD_DONE_REFUSED=""
declare -ga _SD_DONE_WHY=()

# 156: note reason $1 for the directory being reclaimed - once; '' is passed
# over. Compared with [ = ], which a sourced 'shopt -s nocasematch' does not
# change.
_sd_done_why() {
    local _w="${1:-}" _x=""
    [ -n "$_w" ] || return 0
    for _x in "${_SD_DONE_WHY[@]}"; do
        [ "$_x" = "$_w" ] && return 0
    done
    _SD_DONE_WHY+=("$_w")
    return 0
}

# 156: record what the reclaim did with stranded directory $1 (its index in
# the STRANDED_DIR_* results), now that run_stranded_dir_reclaim has finished
# with it, from the notes above. $2: 'skipped' (_sd_reclaim_one returned
# non-zero), 'gone' (the directory no longer exists) or 'here' (it does).
#   gone          no longer there, and something was removed from it
#   skipped       nothing was removed from it, and the reclaim left it before
#                 its removal steps, a step refused it as a whole, or it is
#                 no longer there
#   kept_removed  still there, and something was removed from it
#   kept          still there, nothing removed, and no step refused it
# For a directory kept (kept, kept_removed) the check's own clause on content
# vmbackup did not write (STRANDED_DIR_FOREIGN) follows the reasons noted. It
# reads no clock and no disk. STRANDED_DIR_DONE[$1] is set in ONE assignment,
# "<outcome>|<reasons joined by '; '>", so a report built by the signal or
# exit handlers finds it whole or not at all.
# shellcheck disable=SC2034  # STRANDED_DIR_DONE is read by the email report (another file)
_sd_done_record() {
    local _di="${1:-}" _ds="${2:-}" _dc="" _dw="" _dx=""
    [[ "$_di" =~ ^[0-9]+$ ]] || return 0
    case "$_ds" in
        skipped) _dc="skipped" ;;
        gone)    _dc="skipped"
                 [ "$_SD_DONE_RM" = "true" ] && _dc="gone" ;;
        *)       _dc="kept"
                 if [ "$_SD_DONE_RM" = "true" ]; then
                     _dc="kept_removed"
                 elif [ "$_SD_DONE_REFUSED" = "true" ]; then
                     _dc="skipped"
                 fi ;;
    esac
    [ "${_dc:0:4}" = "kept" ] && _sd_done_why "${STRANDED_DIR_FOREIGN[_di]:-}"
    for _dx in "${_SD_DONE_WHY[@]}"; do
        _dw+="${_dw:+; }${_dx}"
    done
    STRANDED_DIR_DONE[_di]="${_dc}|${_dw}"
    return 0
}

# 0 iff $1 is a directory the reclaim may act in: "${BACKUP_PATH}<name>" with
# BACKUP_PATH absolute and ending '/', <name> one path component that is not
# '.' or '..' (BACKUP_PATH itself or its parent - vm_fs_name keeps both
# unchanged), not the product's own _state, _archive or __HOST_CONFIG__ and not
# lost+found, and a real directory (not a symbolic link). A name beginning with
# '_' or '.' is otherwise accepted: vmbackup writes one for a VM named '_x' or
# '.x', or one whose first character vm_fs_name replaces ('[gone] db' ->
# '_gone__db-<hash>'). Whether it IS a VM's backup directory is the
# stranded-directory check's decision (a VM name in the catalogue maps to it),
# re-confirmed by _sd_reclaim_one through the encoders.
_orphan_dir_is_valid() {
    local _d="${1:-}" _bp="${BACKUP_PATH:-}" _n=""
    [[ "$_bp" == /*/ && -n "$_d" && "$_d" == "$_bp"?* ]] || return 1
    _n="${_d#"$_bp"}"
    [[ "$_n" != */* ]] || return 1
    case "$_n" in
        .|..|_state|_archive|__HOST_CONFIG__|lost+found) return 1 ;;
    esac
    [[ -d "$_d" && ! -L "$_d" ]]
}

# 0 when a live holder has the per-VM lock of $1, or when that cannot be
# judged; 1 when it is free or held only by a dead or reused PID (a lock
# create_lock would reap). The reclaim passes the lock's vm_fs_name token,
# which vm_lock_file maps to its lock file without hashing. Read-only: a dry
# run's stand-in for create_lock.
_sd_lock_live() {
    local _lf="" _pid=""
    if ! declare -F vm_lock_file >/dev/null 2>&1 || ! declare -F vm_lock_holder_live >/dev/null 2>&1; then
        return 0
    fi
    _lf=$(vm_lock_file "${1:-}" 2>/dev/null) || return 0
    [[ -n "$_lf" ]] || return 0
    [[ -e "$_lf" || -L "$_lf" ]] || return 1
    _pid=$(cat "$_lf" 2>/dev/null)
    vm_lock_holder_live "$_pid"
}

# 0 when a live holder has the per-VM lock of a VM whose legacy slug is
# directory name $1 - a lock file "vmbackup-<$1>-<hash>.lock" in LOCK_DIR, the
# hash being VMFS_HASH_HEX lowercase hex digits (vm_fs_name's token of such a
# VM: its legacy slug, '-', the start of the sha256 of its real name) - or
# when that cannot be judged; it then prints that lock file's name. vmrestore
# holds such a lock while it restores that VM by its real name and reads this
# directory through its legacy fallback, even where the catalogue no longer
# records the name. Lock file names given in $2... are passed over: the ones
# _sd_reclaim_one has itself taken, or (dry run) has just judged. Only the VM
# name's lock can match the pattern (when the directory is that VM's legacy
# slug); the directory name's own lock, vmbackup-<$1>.lock, never does. 1
# when no other such lock exists, or only ones whose holder is not live
# (create_lock would reap them). Read-only: such a lock is its holder's, and
# its VM's real name is not known here, so it can be neither taken nor
# removed.
_sd_slug_lock_live() {
    local _n="${1:-}" _ld="${LOCK_DIR:-}" _hw="${VMFS_HASH_HEX:-12}"
    local _f="" _b="" _h="" _x="" _pid="" _skip=false
    shift
    if [[ -z "$_n" || -z "$_ld" || ! "$_hw" =~ ^[1-9][0-9]?$ ]] \
        || ! declare -F vm_lock_holder_live >/dev/null 2>&1; then
        printf '%s' "vmbackup-${_n}-<hash>.lock"
        return 0
    fi
    [[ -e "$_ld" || -L "$_ld" ]] || return 1
    if [[ ! -d "$_ld" || ! -r "$_ld" || ! -x "$_ld" ]]; then
        printf '%s' "vmbackup-${_n}-<hash>.lock"
        return 0
    fi
    for _f in "${_ld}/vmbackup-${_n}-"*.lock; do
        [[ -e "$_f" || -L "$_f" ]] || continue
        _b="${_f##*/}"
        _h="${_b#"vmbackup-${_n}-"}"
        _h="${_h%.lock}"
        [[ "$_h" =~ ^[0-9a-f]+$ && ${#_h} -eq $_hw ]] || continue
        _skip=false
        for _x in "$@"; do
            [[ "$_b" == "$_x" ]] && _skip=true
        done
        [[ "$_skip" == "true" ]] && continue
        _pid=$(cat "$_f" 2>/dev/null)
        if vm_lock_holder_live "$_pid"; then
            printf '%s' "$_b"
            return 0
        fi
    done
    return 1
}

# Release the per-VM locks the reclaim took, by the vm_fs_name tokens it gave
# create_lock - never by a name, so no second sha256sum is needed (see
# _sd_reclaim_one, step 2).
_sd_release_locks() {
    local _l=""
    for _l in "$@"; do
        if ! remove_lock "$_l"; then
            log_warn "retention_module.sh" "run_stranded_dir_reclaim" \
                "Could not release the per-VM lock '$(_sd_shown "$_l")' (lock file vmbackup-$(_sd_shown "$_l").lock) - the next session reaps it as stale"
        fi
    done
    return 0
}

# 155 - THE CHAIN RECORD OF THE CHAIN AT THE TOP OF A MISSING VM'S DIRECTORY.
# Called by _sd_reclaim_own only, and only when its removal pass has removed
# at least one of vmbackup's own entries from the top level of stranded
# directory $2 (VM name $1) and a listing after the pass finds none left:
# the session whose clean-up removes the last of them - the one session of an
# ordinary clean-up or, after a removal that failed, the later session that
# removes the rest. The check never calls it, and neither does a clean-up
# that finds none of vmbackup's own entries to remove: what a person removed
# leaves the record as it is.
# The VM's 'accumulate' chain_health row is marked deleted with
# sqlite_mark_chain_deleted_if_exists: the fields sqlite_mark_chain_deleted
# sets, UPDATE-only, so a row is never created. No write statement is issued
# at all unless the catalogue holds that row in a live state (active,
# archived, broken or marked - sqlite_get_tracked_periods): a VM whose
# catalogue records hold no such chain gets nothing written.
# chain_health is keyed by VM name, and a name can have two directories under
# BACKUP_PATH (its vm_fs_name token and its legacy slug). The row is left as
# it is while the other one holds any of vmbackup's own entries, is not a real
# directory, or cannot be listed: the chain may be that one's.
# Writes nothing in a dry run, when a dry run cannot be ruled out, or when the
# catalogue or the name's encoding cannot be read (the row stays as it is).
# Args: $1 VM name  $2 the directory (as given, never rebuilt from the name)
# Returns: 0 always.
_sd_top_chain_gone() {
    local _tv="${1:-}" _td="${2:-}" _tdb="${SQLITE_DB_PATH:-}"
    local _tc="" _tt="" _tl="" _tn="" _to=""
    local -a _sdc_periods=() _sdc_own=() _sdc_foreign=()
    if ! declare -F is_dry_run >/dev/null 2>&1 || is_dry_run; then
        return 0
    fi
    [[ -n "$_tv" && -n "$_td" && "${BACKUP_PATH:-}" == /*/ ]] || return 0
    [[ "${SQLITE_MODULE_AVAILABLE:-0}" == "1" && -n "$_tdb" && -f "$_tdb" ]] || return 0
    declare -F sqlite_get_tracked_periods >/dev/null 2>&1 || return 0
    declare -F sqlite_mark_chain_deleted_if_exists >/dev/null 2>&1 || return 0
    # A live 'accumulate' record of this VM, or nothing is written.
    _tc=$(sqlite_get_tracked_periods "$_tdb" "$_tv") || return 0
    case $'\n'"${_tc}"$'\n' in
        *$'\n'accumulate$'\n'*) ;;
        *) return 0 ;;
    esac
    # The name's other directory, if it has one.
    if ! _tt=$(vm_fs_name "$_tv" 2>/dev/null) || [[ -z "$_tt" ]]; then
        return 0
    fi
    _tl=$(vm_fs_name_legacy "$_tv")
    [[ -n "$_tl" ]] || return 0
    for _tn in "$_tt" "$_tl"; do
        _to="${BACKUP_PATH}${_tn}"
        [[ "$_to" == "$_td" ]] && continue
        [[ -e "$_to" || -L "$_to" ]] || continue
        if [[ -L "$_to" || ! -d "$_to" ]] || ! _sd_classify "$_to" \
            || [[ ${#_sdc_own[@]} -gt 0 ]]; then
            return 0
        fi
    done
    sqlite_mark_chain_deleted_if_exists "$_tv" "accumulate" "." "retention_orphan"
    return 0
}

# 155 - REMOVING WHAT VMBACKUP ITSELF WROTE AT THE TOP OF A DUE STRANDED
# DIRECTORY. Called by _sd_reclaim_one straight after the orphan tier, in the
# same session, with the directory checked again, its per-VM locks held and
# libvirt listed again - and only for a directory whose countdown this
# version started. The entries are classed again here (_sd_classify): only
# vmbackup's own go; nothing else is removed, changed or followed.
# Nothing goes unless orphan retention is enabled, the configured policy is
# recognised (the wrapper has reported either refusal), the protection flag
# of the VM's 'accumulate' chain is read and clear (fail-closed) and, when
# .archives is among the entries, the archived chains in it can be listed (a
# failed listing is never taken for "no chain": their removal could not be
# recorded).
# A removal that fails stops the pass with an ERROR; what it removed stays
# removed and recorded, and the next full session takes up the rest.
# Records:
#  - a retention_events 'delete' row (target_type orphan_dir_entries,
#    target_path the directory, the bytes freed) and a file_operations row,
#    as for a period folder of this reclaim;
#  - a chain_events 'chain_deleted' row for each archived chain (a real
#    directory .archives/chain-*) that the removal of .archives took away
#    whole, as _stranded_accum_pass writes it (the chain's name, period
#    'accumulate', the directory, the chain's normalised path, its restore
#    points and bytes measured before removal, reason retention_orphan) with
#    this reclaim's trigger. A chain still on disk after a failed removal
#    gets none; the next pass lists what is left;
#  - the VM's 'accumulate' chain_health row marked deleted by the pass that
#    removes the last of vmbackup's own entries: it removed at least one, and
#    a listing after it finds none left (_sd_top_chain_gone). A pass that
#    finds none to remove, or removes none, writes no chain record.
# A preview says in one line what it would remove (how many entries, their
# bytes, the first names) and removes nothing.
# Args: $1 VM name  $2 directory (as given, never rebuilt from the name)
#       $3 'false' = remove; anything else = preview only
#       $4 directory as logged  $5 VM name as logged
# Returns: 1 when a removal failed or was refused by the safety check; 0
#          otherwise (removed, previewed, kept by a guard, nothing to do).
_sd_reclaim_own() {
    local _ov="${1:-}" _od="${2:-}" _oarg="${3:-true}" _ops="${4:-}" _ovs="${5:-}"
    local _om="retention_module.sh" _ofn="run_stranded_dir_reclaim"
    local _odry=true _opc="" _oprc=0 _og="" _op="" _ob="" _oi=0 _orm=0 _owhy=""
    local _ondone=0 _obdone=0 _obtotal=0 _olast="" _ofail="" _osrc=""
    local _oarch=false _oj=0 _opt=0 _orp="" _olist=""
    local -a _sdc_periods=() _sdc_own=() _sdc_foreign=() _osz=()
    local -a _sa_found=() _och=() _ochb=() _ochp=()
    [[ -n "$_ops" ]] || _ops=$(_sd_shown "$_od")
    [[ -n "$_ovs" ]] || _ovs=$(_sd_shown "$_ov")

    # A real removal only when the caller says so, the preview setting is off
    # and the session is not a dry run; anything else previews.
    if [ "$_oarg" = "false" ] && [ "${RETENTION_ORPHAN_DRY_RUN:-false}" != "true" ] \
        && declare -F is_dry_run >/dev/null 2>&1 && ! is_dry_run; then
        _odry=false
    fi

    # The wrapper's own refusals (it has logged them): not a backup directory
    # directly under BACKUP_PATH, orphan retention disabled, or a configured
    # policy that is not recognised - nothing is removed.
    _orphan_dir_is_valid "$_od" || return 0
    [ "${RETENTION_ORPHAN_ENABLED:-true}" = "true" ] || return 0
    if ! declare -F vm_configured_policy_is_known >/dev/null 2>&1 \
        || ! vm_configured_policy_is_known "$_ov" >/dev/null 2>&1; then
        return 0
    fi

    # The directory's entries, listed again now.
    if ! _sd_classify "$_od"; then
        log_warn "$_om" "$_ofn" \
            "Backup directory ${_ops} (VM '${_ovs}'): its top-level entries could not be listed before the clean-up - nothing vmbackup wrote at its top level is removed this session (fail-closed)"
        _sd_done_why "its top-level entries could not be listed before the clean-up"
        return 0
    fi
    # None of vmbackup's own is there: nothing to remove, to log or to record.
    # No chain record is read or written - a directory of period folders, and
    # one whose own entries a person removed, keeps its VM's as they are.
    if [[ ${#_sdc_own[@]} -eq 0 ]]; then
        return 0
    fi

    # The grace period, for the rows (the limit that decided; 0 when not a
    # valid value), as _remove_orphan_period records it.
    _og="${RETENTION_ORPHAN_DIR_GRACE_DAYS-7}"
    [[ "$_og" =~ ^[1-9][0-9]{0,5}$ ]] || _og=0

    # Protection: the VM's 'accumulate' chain_health row, read once and
    # fail-closed, as _remove_orphan_period reads a period folder's.
    _opc=$(sqlite_get_protected_chain_count "${VMBACKUP_DB:-${BACKUP_PATH%/}/_state/vmbackup.db}" "$_ov" "accumulate")
    _oprc=$?
    if [[ $_oprc -ne 0 || ! "$_opc" =~ ^[0-9]+$ ]]; then
        log_warn "$_om" "$_ofn" \
            "Keeping what vmbackup wrote at the top level of backup directory ${_ops} (VM '${_ovs}'): the protection flag of its 'accumulate' chain cannot be read from the catalogue (rc $_oprc) - treated as protected (fail-closed)"
        if declare -f log_retention_action >/dev/null 2>&1; then
            log_retention_action "skip" "$_ov" "orphan_dir_entries" "$_od" "accumulate" \
                "accumulate" "$_og" "${#_sdc_own[@]}" "0" "0" \
                "protection_unreadable" "orphan_dir" "true" "orphan_retention"
        fi
        _sd_done_why "the protection flag of its 'accumulate' chain cannot be read from the catalogue"
        return 0
    fi
    if [[ ! "$_opc" =~ ^0+$ ]]; then
        log_info "$_om" "$_ofn" \
            "Keeping what vmbackup wrote at the top level of backup directory ${_ops} (VM '${_ovs}'): its 'accumulate' chain is protected (purge_eligible=0)"
        if declare -f log_retention_action >/dev/null 2>&1; then
            log_retention_action "skip" "$_ov" "orphan_dir_entries" "$_od" "accumulate" \
                "accumulate" "$_og" "${#_sdc_own[@]}" "0" "0" \
                "protected" "orphan_dir" "true" "orphan_retention"
        fi
        _sd_done_why "its 'accumulate' chain is protected (purge_eligible=0)"
        return 0
    fi

    # The archived chains in .archives (real directories named chain-*, as
    # _stranded_accum_pass lists them), listed before anything is removed or
    # previewed: each one removed is recorded below, so a listing that fails
    # keeps everything this session.
    for _oi in "${!_sdc_own[@]}"; do
        [ "${_sdc_own[_oi]}" = "D/.archives" ] && _oarch=true
    done
    if [[ "$_oarch" == true ]]; then
        if ! _stranded_find0 "${_od}/.archives" -mindepth 1 -maxdepth 1 -type d -name "chain-*"; then
            log_warn "$_om" "$_ofn" \
                "Backup directory ${_ops} (VM '${_ovs}'): the archived chains in its .archives could not be listed before the clean-up, so their removal could not be recorded - nothing vmbackup wrote at its top level is removed this session (fail-closed)"
            _sd_done_why "the archived chains in its .archives could not be listed before the clean-up, so their removal could not be recorded"
            return 0
        fi
        _och=("${_sa_found[@]}")
    fi

    # Sizes, measured before anything is removed (0 when du cannot say).
    for _oi in "${!_sdc_own[@]}"; do
        _ob=$(du -sb -- "${_od}/${_sdc_own[_oi]:2}" 2>/dev/null | cut -f1)
        [[ "$_ob" =~ ^[0-9]+$ ]] || _ob=0
        _osz[_oi]="$_ob"
        _obtotal=$(( _obtotal + _ob ))
    done

    # Preview (--dry-run or RETENTION_ORPHAN_DRY_RUN=true), after every guard:
    # one line for the directory, as _stranded_accum_pass previews an
    # accumulate chain - how many entries a real run would remove, their
    # bytes and the first names. log_retention_action writes nothing under
    # the global dry run.
    if [[ "$_odry" == true ]]; then
        for _oi in "${!_sdc_own[@]}"; do
            [[ $_oi -lt 5 ]] || break
            _olist+="${_olist:+, }'$(_sd_shown "${_sdc_own[_oi]:2}")'"
        done
        [[ ${#_sdc_own[@]} -gt 5 ]] && _olist+=", ..."
        log_info "$_om" "$_ofn" \
            "[DRY RUN] Would remove what vmbackup wrote at the top level of backup directory ${_ops} (VM '${_ovs}', its grace period has run out): ${#_sdc_own[@]} entr(ies), ${_obtotal} bytes - ${_olist}"
        if declare -f log_retention_action >/dev/null 2>&1; then
            log_retention_action "delete" "$_ov" "orphan_dir_entries" "$_od" "accumulate" \
                "accumulate" "$_og" "${#_sdc_own[@]}" "0" "$_obtotal" \
                "" "orphan_dir" "dry_run" "orphan_retention"
        fi
        return 0
    fi

    # The chain_deleted figures of each archived chain, measured before
    # anything is removed (as _stranded_accum_pass measures them).
    for _oj in "${!_och[@]}"; do
        _ob=$(du -sb -- "${_och[_oj]}" 2>/dev/null | cut -f1)
        [[ "$_ob" =~ ^[0-9]+$ ]] || _ob=0
        _opt=0
        if _orp=$(_accum_restore_points "${_och[_oj]}"); then
            _opt="${_orp%% *}"
        fi
        [[ "$_opt" =~ ^[0-9]+$ ]] || _opt=0
        _ochb[_oj]="$_ob"
        _ochp[_oj]="$_opt"
    done

    # Real removal, one entry at a time. Each is judged again at the moment
    # it goes: still the kind of entry vmbackup writes under its name (the
    # symbolic-link test first, so a link is never followed), or it is kept.
    # An entry counts as removed when it is gone; a step fails when rm
    # reports failure or the entry is still there, and the pass stops.
    for _oi in "${!_sdc_own[@]}"; do
        _op="${_od}/${_sdc_own[_oi]:2}"
        if [[ ! -L "$_op" && ! -e "$_op" ]]; then
            continue
        fi
        if [ "${_sdc_own[_oi]:0:2}" = "D/" ]; then
            if [[ -L "$_op" || ! -d "$_op" ]]; then
                log_warn "$_om" "$_ofn" \
                    "Keeping $(_sd_shown "$_op") (VM '${_ovs}'): it is no longer the real directory it was listed as"
                _sd_done_why "it is no longer the real directory it was listed as"
                continue
            fi
            if ! _is_safe_to_remove "$_op"; then
                _ofail="$_op"
                _owhy="it fails the safety check (_is_safe_to_remove)"
                break
            fi
            rm -rf --one-file-system -- "$_op"
            _orm=$?
            # A chain_deleted event for each archived chain this removal took
            # away whole: every one when .archives is gone, and after a failed
            # removal those it took. A chain still there gets none.
            if [ "${_sdc_own[_oi]}" = "D/.archives" ]; then
                for _oj in "${!_och[@]}"; do
                    [[ -e "${_och[_oj]}" || -L "${_och[_oj]}" ]] && continue
                    if declare -f sqlite_log_chain_event >/dev/null 2>&1; then
                        sqlite_log_chain_event "chain_deleted" "$_ov" "${_och[_oj]##*/}" "accumulate" \
                            "$_od" "$(_accum_norm_path "${_och[_oj]}")" "${_ochp[_oj]}" "${_ochb[_oj]}" \
                            "retention_orphan" "orphan_dir"
                    fi
                done
            fi
        else
            if [[ -L "$_op" || ! -f "$_op" ]]; then
                log_warn "$_om" "$_ofn" \
                    "Keeping $(_sd_shown "$_op") (VM '${_ovs}'): it is no longer the regular file it was listed as"
                _sd_done_why "it is no longer the regular file it was listed as"
                continue
            fi
            rm -f -- "$_op"
            _orm=$?
        fi
        if [[ ! -L "$_op" && ! -e "$_op" ]]; then
            _ondone=$(( _ondone + 1 ))
            _obdone=$(( _obdone + _osz[_oi] ))
            _olast="$_op"
        fi
        if [[ $_orm -ne 0 || -L "$_op" || -e "$_op" ]]; then
            _ofail="$_op"
            _owhy="rm exited with status $_orm"
            break
        fi
    done

    # What this pass removed is recorded before it returns, also when a later
    # entry failed.
    if [[ $_ondone -gt 0 ]]; then
        _SD_DONE_RM=true
        if declare -f log_retention_action >/dev/null 2>&1; then
            log_retention_action "delete" "$_ov" "orphan_dir_entries" "$_od" "accumulate" \
                "accumulate" "$_og" "$_ondone" "0" "$_obdone" \
                "" "orphan_dir" "true" "orphan_retention"
        fi
        # log_file_operation measures its path itself when the size it is
        # given is not above 0: a 0-byte removal is recorded against an entry
        # this pass removed (gone), never against what stays in the directory.
        _osrc="$_od"
        [[ $_obdone -gt 0 ]] || _osrc="$_olast"
        if declare -f log_file_operation >/dev/null 2>&1; then
            log_file_operation "delete" "$_ov" "$_osrc" "" "flat_chain" \
                "Orphan retention (VM gone from libvirt): $_ondone of ${#_sdc_own[@]} top-level entries vmbackup wrote" \
                "_sd_reclaim_own" "true" "" "$_obdone"
        fi
        log_info "$_om" "$_ofn" \
            "Removed $_ondone of ${#_sdc_own[@]} top-level entr(ies) vmbackup wrote in backup directory ${_ops} (VM '${_ovs}', ${_obdone} bytes)"
    fi
    # chain_health: marked only by the pass that removes the last of
    # vmbackup's own entries - this pass removed at least one, and the
    # directory, listed again now, holds none (after a clean pass, after a
    # failed step, and when an entry was kept because it is no longer
    # vmbackup's kind). A pass that removed nothing marks nothing, and
    # neither does one whose listing fails: the row stays as it is.
    if [[ $_ondone -gt 0 ]] && _sd_classify "$_od" && [[ ${#_sdc_own[@]} -eq 0 ]]; then
        _sd_top_chain_gone "$_ov" "$_od"
    fi
    if [[ -n "$_ofail" ]]; then
        log_error "$_om" "$_ofn" \
            "Could not remove $(_sd_shown "$_ofail") from backup directory ${_ops} (VM '${_ovs}'): ${_owhy} - nothing further that vmbackup wrote at its top level is removed this session; the directory stays with its absence record open, and the next full session takes up the rest without a new grace period"
        _sd_done_why "$_owhy"
        return 1
    fi
    return 0
}

# Reclaim ONE due stranded directory (the section banner has the steps).
# Args: $1 path  $2 VM name  $3 form (token|legacy)  $4 path as logged
#       $5 VM name as logged
#       $6 'true' when the countdown that ran out is one a version with 155
#          started (STRANDED_DIR_OWNCLOCK), so step 4b runs; anything else,
#          or no $6, and step 4b is skipped
# Returns: 0 when the reclaim ran; 1 when the directory was skipped (nothing
#          in it touched).
_sd_reclaim_one() {
    local _rp="${1:-}" _rv="${2:-}" _rf="${3:-}" _rps="${4:-}" _rvs="${5:-}"
    local _rm="retention_module.sh" _rfn="run_stranded_dir_reclaim"
    local _rn="" _rform="" _rtv="" _rtd="" _rl="" _rheld="" _rpfx="" _rverb="Reclaiming"
    local _rout="" _rrc=0 _rln="" _rtok="" _rwhy="" _rcount=0 _rleft="" _rdry=false
    local _rleg="" _rslug="" _rlockwhy="" _rprev=false
    local -a _rlk=() _rlocks=()
    # 155: $6 'true' = the countdown that ran out is one this version started,
    # so what vmbackup wrote at the directory's top level goes too (step 4b).
    local _rown="${6:-false}" _rwhat="nothing else in it is touched" _rownarg=true
    if [ "$_rown" = "true" ]; then
        _rwhat="what vmbackup itself wrote at its top level goes with them (unless its 'accumulate' chain is protected), and nothing vmbackup did not write is touched"
    fi
    if is_dry_run; then
        _rdry=true
        _rpfx="[DRY RUN] "
        _rverb="[DRY RUN] Would reclaim"
    elif [[ "${RETENTION_ORPHAN_DRY_RUN:-false}" == "true" ]]; then
        _rprev=true
        _rverb="[DRY RUN] Would reclaim"
    fi
    [[ -n "$_rps" ]] || _rps=$(_sd_shown "$_rp")
    [[ -n "$_rvs" ]] || _rvs=$(_sd_shown "$_rv")

    # 156: the notes for the email report start empty for this directory.
    _SD_DONE_RM=""
    _SD_DONE_REFUSED=""
    _SD_DONE_WHY=()

    # 1) Still the directory the sweep classed, in the form it recorded.
    _rn="${_rp#"${BACKUP_PATH:-}"}"
    if ! _orphan_dir_is_valid "$_rp" || ! _rform=$(_sd_maps_to "$_rv" "$_rn") \
        || [[ "$_rform" != "$_rf" ]]; then
        log_warn "$_rm" "$_rfn" \
            "${_rpfx}Backup directory ${_rps} (VM '${_rvs}') is not reclaimed this session: it is no longer a directory directly under BACKUP_PATH that its VM name maps to as the check found it - nothing in it is removed"
        _sd_done_why "it is no longer a directory directly under BACKUP_PATH that its VM name maps to as the check found it"
        return 1
    fi

    # 2) The per-VM locks: the VM name's, and the directory name's when
    #    vm_fs_name differs between the two. Each is taken (a dry run: read)
    #    and released by its vm_fs_name token, _rtv or _rtd, computed once
    #    here and checked - never by the name, just as vmrestore takes and
    #    releases its lock by the token. A token must be its own vm_fs_name
    #    (checked below: vm_fs_name keeps a name made only of [A-Za-z0-9._-]
    #    unchanged, without hashing), so create_lock, _sd_lock_live and
    #    remove_lock find the same lock file with no second sha256sum, and a
    #    hash that fails later cannot leave a lock held. Never waited for.
    #    Then the lock of any VM whose legacy slug is the directory's name,
    #    which can only be read (_sd_slug_lock_live); the two above are passed
    #    over there - this session holds them, or (dry run) has just judged
    #    them.
    if ! _rtv=$(vm_fs_name "$_rv" 2>/dev/null) || [[ -z "$_rtv" ]] \
        || ! _rtd=$(vm_fs_name "$_rn" 2>/dev/null) || [[ -z "$_rtd" ]] \
        || [[ "$(vm_fs_name "$_rtv" 2>/dev/null)" != "$_rtv" ]] \
        || [[ "$(vm_fs_name "$_rtd" 2>/dev/null)" != "$_rtd" ]]; then
        log_warn "$_rm" "$_rfn" \
            "${_rpfx}Backup directory ${_rps} (VM '${_rvs}') is not reclaimed this session: vm_fs_name could not encode its VM name or its directory name as a per-VM lock token, so its per-VM locks cannot be taken - nothing in it is removed"
        _sd_done_why "vm_fs_name could not encode its VM name or its directory name as a per-VM lock token, so its per-VM locks cannot be taken"
        return 1
    fi
    _rlk=("$_rtv")
    [[ "$_rtd" != "$_rtv" ]] && _rlk+=("$_rtd")
    for _rl in "${_rlk[@]}"; do
        if [[ "$_rdry" == "true" ]]; then
            if _sd_lock_live "$_rl"; then
                _rheld="$_rl"
                break
            fi
        elif declare -F create_lock >/dev/null 2>&1 && create_lock "$_rl"; then
            _rlocks+=("$_rl")
        else
            _rheld="$_rl"
            break
        fi
    done
    if [[ -n "$_rheld" ]]; then
        _rlockwhy="the per-VM lock '$(_sd_shown "$_rheld")' (lock file vmbackup-$(_sd_shown "$_rheld").lock) is held by a live vmbackup, vmrestore or virtnbdbackup process (or could not be taken)"
    elif _rslug=$(_sd_slug_lock_live "$_rn" "vmbackup-${_rtv}.lock" "vmbackup-${_rtd}.lock"); then
        _rlockwhy="the per-VM lock file '$(_sd_shown "$_rslug")' of a VM whose legacy slug is this directory's name is held by a live vmbackup, vmrestore or virtnbdbackup process (or could not be judged)"
    fi
    if [[ -n "$_rlockwhy" ]]; then
        log_warn "$_rm" "$_rfn" \
            "${_rpfx}Backup directory ${_rps} (VM '${_rvs}') skipped this session because the VM is locked: ${_rlockwhy} - nothing in it is removed; it is tried again next session"
        _sd_done_why "the VM is locked: ${_rlockwhy}"
        _sd_release_locks "${_rlocks[@]}"
        return 1
    fi

    # 3) libvirt again, with the locks held. Each listed name is encoded once
    #    (vm_fs_name and vm_fs_name_legacy, each outcome checked) and compared
    #    with the directory's name only through those two results; a name
    #    either cannot encode makes the listing unusable.
    _rout=$(lv_list_all_domains)
    _rrc=$?
    if [[ $_rrc -ne 0 ]]; then
        _rwhy="the libvirt domain listing (virsh list --all --name) exited with status $_rrc"
    else
        while IFS= read -r _rln; do
            [[ -n "$_rln" ]] || continue
            _rcount=$(( _rcount + 1 ))
            if ! _rtok=$(vm_fs_name "$_rln" 2>/dev/null) || [[ -z "$_rtok" ]]; then
                _rwhy="vm_fs_name could not encode the listed VM name '$(_sd_shown "$_rln")'"
                break
            fi
            if ! _rleg=$(vm_fs_name_legacy "$_rln" 2>/dev/null) || [[ -z "$_rleg" ]]; then
                _rwhy="vm_fs_name_legacy could not encode the listed VM name '$(_sd_shown "$_rln")'"
                break
            fi
            if [[ "$_rtok" == "$_rn" || "$_rleg" == "$_rn" ]]; then
                _rwhy="the listed VM '$(_sd_shown "$_rln")' maps to it"
                break
            fi
        done <<< "$_rout"
        if [[ -z "$_rwhy" && $_rcount -eq 0 ]]; then
            _rwhy="the libvirt domain listing (virsh list --all --name) listed no VM"
        fi
    fi
    if [[ -n "$_rwhy" ]]; then
        log_warn "$_rm" "$_rfn" \
            "${_rpfx}Backup directory ${_rps} (VM '${_rvs}') is not reclaimed this session: libvirt was listed again before anything was removed and ${_rwhy} - nothing in it is removed"
        _sd_done_why "libvirt was listed again before anything was removed and ${_rwhy}"
        _sd_release_locks "${_rlocks[@]}"
        return 1
    fi

    # 4) The reclaim, through the unbacked-VM wrapper (trigger orphan_dir).
    log_info "$_rm" "$_rfn" \
        "${_rverb} backup directory ${_rps} (VM '${_rvs}' is not in libvirt and its grace period has run out): every period folder in it goes, whatever its age - the grace period alone decides - subject to every retention guard except keep-last; ${_rwhat}, and the directory itself is removed once nothing is left in it"
    run_retention_for_unbacked_vm "$_rv" "orphan_dir" "$_rp"

    # 4b) 155: what vmbackup itself wrote at the top level of the directory,
    #     in the same session and under the same locks - only under a
    #     countdown this version started (_rown). A dry run and
    #     RETENTION_ORPHAN_DRY_RUN='true' preview.
    if [ "$_rown" = "true" ]; then
        [[ "$_rdry" == "true" || "$_rprev" == "true" ]] || _rownarg=false
        _sd_reclaim_own "$_rv" "$_rp" "$_rownarg" "$_rps" "$_rvs"
    fi

    # 5) Nothing left in it: close its absence record FIRST, then remove it.
    #    The 'reclaimed' row is written before the directory is removed, and
    #    the directory is removed only once that row is written. So whatever
    #    lands at this path afterwards - a directory re-created there, content
    #    copied in between the emptiness check and the removal, or a refill
    #    after a removal that failed - finds the record closed and starts a new
    #    clock (the check opens a new record and shows the full grace period)
    #    instead of inheriting the old absence start and being reclaimed with
    #    no countdown. A row that cannot be written keeps the directory, empty,
    #    with its record open: removing it then would leave the record open
    #    behind it. A dry run, or RETENTION_ORPHAN_DRY_RUN='true', writes no
    #    row and removes nothing: the directory stays, its record open.
    if [[ -d "$_rp" && ! -L "$_rp" ]] \
        && _rleft=$(find "$_rp" -mindepth 1 -maxdepth 1 -print -quit 2>/dev/null) \
        && [[ -z "$_rleft" ]]; then
        if [[ "$_rdry" == "true" || "$_rprev" == "true" ]]; then
            log_info "$_rm" "$_rfn" \
                "[DRY RUN] Would remove backup directory ${_rps}: nothing is in it"
        elif ! _sd_record "backup_dir_cleared" "$_rp" "$_rv" "reclaimed"; then
            log_error "$_rm" "$_rfn" \
                "Not removing the empty backup directory ${_rps} (VM '${_rvs}'): its absence record could not be closed in the catalogue, so the directory stays, empty, with its record open"
            _sd_done_why "its absence record could not be closed in the catalogue, so the directory stays, empty, with its record open"
        elif rmdir -- "$_rp" 2>/dev/null; then
            _SD_DONE_RM=true
            log_info "$_rm" "$_rfn" \
                "Removed backup directory ${_rps} (VM '${_rvs}'): nothing is left in it, and its absence record is closed"
        else
            log_error "$_rm" "$_rfn" \
                "Could not remove the backup directory ${_rps} (VM '${_rvs}') found empty - it may have been refilled or removed meanwhile; its absence record is closed, so a later session that finds it counts it afresh from the full grace period (RETENTION_ORPHAN_DIR_GRACE_DAYS)"
            _sd_done_why "found empty - it may have been refilled or removed meanwhile; its absence record is closed, so a later session that finds it counts it afresh from the full grace period (RETENTION_ORPHAN_DIR_GRACE_DAYS)"
        fi
    fi

    # 6) Release the locks (by the tokens they were taken by).
    _sd_release_locks "${_rlocks[@]}"
    return 0
}

# The reclaim step of a full session (vmbackup.sh main, straight after
# run_stranded_dir_sweep). Returns 0 always.
run_stranded_dir_reclaim() {
    local _rm="retention_module.sh" _rfn="run_stranded_dir_reclaim"
    local _ri=0 _rndue=0 _rnskip=0 _rngone=0 _rpfx="" _racted=false _rstate=""
    is_dry_run && _rpfx="[DRY RUN] "
    # 156: a directory is acted on, and what was done with it recorded for the
    # email report, only in a real run without RETENTION_ORPHAN_DRY_RUN='true'
    # (as _sd_reclaim_one decides): a preview records nothing.
    [[ -z "$_rpfx" && "${RETENTION_ORPHAN_DRY_RUN:-false}" != "true" ]] && _racted=true
    if [[ "${STRANDED_SWEEP_STATE:-}" != "checked" ]]; then
        log_debug "$_rm" "$_rfn" \
            "No backup directory reclaimed: the stranded backup directory check did not use a libvirt listing this session (state '${STRANDED_SWEEP_STATE:-not run}')"
        return 0
    fi
    for (( _ri = 0; _ri < ${#STRANDED_DIR_PATH[@]}; _ri++ )); do
        [[ "${STRANDED_DIR_DUE[_ri]:-}" == "true" && "${STRANDED_DIR_RESOLVED[_ri]:-}" == "true" ]] || continue
        [[ "${STRANDED_DIR_FORM[_ri]:-}" == "token" || "${STRANDED_DIR_FORM[_ri]:-}" == "legacy" ]] || continue
        _rndue=$(( _rndue + 1 ))
        if _sd_reclaim_one "${STRANDED_DIR_PATH[_ri]}" "${STRANDED_DIR_VM[_ri]}" \
                "${STRANDED_DIR_FORM[_ri]}" "${STRANDED_DIR_PATH_SHOWN[_ri]:-}" \
                "${STRANDED_DIR_VM_SHOWN[_ri]:-}" "${STRANDED_DIR_OWNCLOCK[_ri]:-false}"; then
            _rstate="here"
            [[ -e "${STRANDED_DIR_PATH[_ri]}" || -L "${STRANDED_DIR_PATH[_ri]}" ]] \
                || { _rngone=$(( _rngone + 1 )); _rstate="gone"; }
        else
            _rnskip=$(( _rnskip + 1 ))
            _rstate="skipped"
        fi
        # 156: recorded now, once the reclaim has finished with the directory.
        [[ "$_racted" == true ]] && _sd_done_record "$_ri" "$_rstate"
    done
    [[ $_rndue -gt 0 ]] || return 0
    log_info "$_rm" "$_rfn" \
        "${_rpfx}Stranded backup directory reclaim: ${_rndue} due, ${_rnskip} skipped (nothing in them removed), ${_rngone} emptied and removed"
    return 0
}

#################################################################################
# MODULE INITIALIZATION
#################################################################################

log_debug "retention_module.sh" "init" \
    "Retention module v${RETENTION_MODULE_VERSION} loaded"
