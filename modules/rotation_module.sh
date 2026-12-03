#!/bin/bash

#################################################################################
# Rotation Module - VM-First Backup Directory Structure
#
# Provides rotation policy management and directory structure for vmbackup.
# Replaces month-first (BACKUP_PATH/YYYYMM/VM/) with VM-first 
# (BACKUP_PATH/VM/period/) layout with configurable rotation policies.
#
# SCHEMA VERSION: 3.0 (2026-02-01)
#
# Rotation Policies:
#   daily     - New period each day (YYYYMMDD)
#   weekly    - New period each Monday (YYYY-Www, ISO 8601)
#   monthly   - New period each month (YYYYMM)
#   accumulate- Single flat directory, no rotation
#   never     - Skip VM entirely
#
# Dependencies:
#   - BACKUP_PATH: Base backup directory (from vmbackup.sh or config)
#   - STATE_DIR: State directory for CSVs and manifests
#   - log_info, log_warn, log_error, log_debug: Logging functions
#
# Usage:
#   source rotation_module.sh
#   load_rotation_config "default"
#   policy=$(get_vm_rotation_policy "test-vm")
#   backup_dir=$(get_vm_backup_dir "test-vm")
#
#################################################################################

# Guard against multiple inclusion
[[ -n "${_ROTATION_MODULE_LOADED:-}" ]] && return 0
readonly _ROTATION_MODULE_LOADED=1

# Module version
readonly ROTATION_MODULE_VERSION="3.0"

#################################################################################
# DEFAULT CONFIGURATION
#################################################################################

# Default rotation policy (daily|weekly|monthly|accumulate|never)
# Note: BACKUP_ROTATION_POLICY is the runtime variable, DEFAULT_ROTATION_POLICY from config
BACKUP_ROTATION_POLICY="${DEFAULT_ROTATION_POLICY:-${BACKUP_ROTATION_POLICY:-monthly}}"

# Retention limits per policy
RETENTION_DAYS="${RETENTION_DAYS:-7}"
RETENTION_WEEKS="${RETENTION_WEEKS:-4}"
RETENTION_MONTHS="${RETENTION_MONTHS:-3}"

# Accumulate safety limits
ACCUMULATE_WARN_DEPTH="${ACCUMULATE_WARN_DEPTH:-100}"
ACCUMULATE_HARD_LIMIT="${ACCUMULATE_HARD_LIMIT:-365}"

# Per-VM policy overrides (associative array)
# Initialize only if not already declared
if ! declare -p VM_POLICY &>/dev/null; then
    declare -gA VM_POLICY=()
fi

# VM exclusion patterns (array of globs)
if ! declare -p EXCLUDE_PATTERNS &>/dev/null; then
    declare -ga EXCLUDE_PATTERNS=()
fi

# Config instance (for multi-instance support)
CONFIG_INSTANCE="${CONFIG_INSTANCE:-default}"

#################################################################################
# CONFIGURATION LOADING
#################################################################################

# Load rotation configuration from config directory
# Args: $1 - instance name (default: "default")
# Returns: 0 on success, 1 on error
load_rotation_config() {
    local instance="${1:-default}"
    # Use SCRIPT_DIR (project root set by vmbackup.sh), not module directory
    local script_dir="${SCRIPT_DIR:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
    local config_dir="${script_dir}/config/${instance}"
    
    CONFIG_INSTANCE="$instance"
    
    # Main config
    local main_config="${config_dir}/vmbackup.conf"
    if [[ -f "$main_config" ]]; then
        # shellcheck source=/dev/null
        source "$main_config" || {
            log_error "rotation_module.sh" "load_rotation_config" \
                "Failed to source: $main_config"
            return 1
        }
        # Re-normalize BACKUP_PATH trailing slash (config file may not have it)
        [[ -n "$BACKUP_PATH" && "$BACKUP_PATH" != */ ]] && BACKUP_PATH="${BACKUP_PATH}/"
        # Re-derive the runtime policy with the module-scope bridge expression
        # (keep the two identical): that line ran once, at source time, so its
        # result depended on whether the caller had sourced this config first.
        BACKUP_ROTATION_POLICY="${DEFAULT_ROTATION_POLICY:-${BACKUP_ROTATION_POLICY:-monthly}}"
        log_config_event "config_loaded" "$main_config" "" \
            "BACKUP_ROTATION_POLICY" "$BACKUP_ROTATION_POLICY" "" "all_vms" "load_rotation_config"
        log_config_event "config_loaded" "$main_config" "" \
            "RETENTION_DAYS" "$RETENTION_DAYS" "" "all_vms" "load_rotation_config"
        log_config_event "config_loaded" "$main_config" "" \
            "RETENTION_WEEKS" "$RETENTION_WEEKS" "" "all_vms" "load_rotation_config"
        log_config_event "config_loaded" "$main_config" "" \
            "RETENTION_MONTHS" "$RETENTION_MONTHS" "" "all_vms" "load_rotation_config"
        log_config_event "config_loaded" "$main_config" "" \
            "RETENTION_ORPHAN_ENABLED" "${RETENTION_ORPHAN_ENABLED:-true}" "" "all_vms" "load_rotation_config"
        log_config_event "config_loaded" "$main_config" "" \
            "RETENTION_ORPHAN_MAX_AGE_DAYS" "${RETENTION_ORPHAN_MAX_AGE_DAYS:-90}" "" "all_vms" "load_rotation_config"
        log_config_event "config_loaded" "$main_config" "" \
            "RETENTION_ORPHAN_MIN_AGE_DAYS" "${RETENTION_ORPHAN_MIN_AGE_DAYS:-7}" "" "all_vms" "load_rotation_config"
    else
        log_debug "rotation_module.sh" "load_rotation_config" \
            "No config file, using defaults: $main_config"
    fi
    
    # Per-VM overrides
    local overrides="${config_dir}/vm_overrides.conf"
    if [[ -f "$overrides" ]]; then
        # shellcheck source=/dev/null
        # FF-119: fail closed on an unsourceable overrides file.
        source "$overrides" || {
            log_error "rotation_module.sh" "load_rotation_config" \
                "Failed to source overrides: $overrides — refusing to run with a partial VM_POLICY (never/accumulate would silently revert to periodic; fail-closed)"
            return 1
        }
        local override_count="${#VM_POLICY[@]}"
        log_debug "rotation_module.sh" "load_rotation_config" \
            "Loaded VM overrides: ${override_count} entries"
    fi
    
    # Exclusion patterns
    local exclude_file="${config_dir}/exclude_patterns.conf"
    if [[ -f "$exclude_file" ]]; then
        # shellcheck source=/dev/null
        # FF-119: fail closed on an unsourceable exclusions file.
        source "$exclude_file" || {
            log_error "rotation_module.sh" "load_rotation_config" \
                "Failed to source exclusions: $exclude_file — refusing to run with a partial EXCLUDE_PATTERNS (excluded VMs would be backed up; fail-closed)"
            return 1
        }
        local exclude_count=0
        [[ -n "${EXCLUDE_PATTERNS[*]:-}" ]] && exclude_count="${#EXCLUDE_PATTERNS[@]}"
        log_debug "rotation_module.sh" "load_rotation_config" \
            "Loaded exclusion patterns: ${exclude_count} entries"
    fi
    
    return 0
}

#################################################################################
# CORE ROTATION FUNCTIONS
#################################################################################

# Safe default for an unrecognised configured rotation policy (OBS-09).
# accumulate is the only policy whose backup dir is the VM root. Before this
# check existed, a VM with an unrecognised policy was backed up there too, so
# falling back to accumulate keeps its backups under the same directory.
# A function, not a variable: config is sourced into the live shell, where one
# stray NAME=value line could reassign a variable.
_rotation_policy_safe_default() {
    echo "accumulate"
}

# Run identity for the policy-warning store: the vmbackup pid ($$ stays the
# main shell's pid inside command substitution), that process's start time and
# the kernel boot id, so no two runs share a store, even across reboots.
# Returns: pid.starttime.boot_id on stdout; 1 if unreadable
_policy_warn_runid() {
    local proc_stat boot_id
    local -a fields
    read -r proc_stat < "/proc/$$/stat" || return 1
    # comm (field 2) may contain spaces and parens, so split after its closing
    # ") "; starttime (field 22) is then the 20th field.
    read -r -a fields <<< "${proc_stat##*) }"
    read -r boot_id < /proc/sys/kernel/random/boot_id || return 1
    [[ "${fields[19]}" =~ ^[0-9]+$ && "$boot_id" =~ ^[0-9a-f-]+$ ]] || return 1
    echo "$$.${fields[19]}.${boot_id}"
}

# Path of the per-run marker directory for _policy_warn_once; deriving it
# creates nothing. Base: ROTATION_POLICY_WARN_DIR, else TMPDIR, else /tmp;
# never under BACKUP_PATH, whose live files are replicated mid-run.
# Returns: store path on stdout; 1 if underivable or under BACKUP_PATH
_policy_warn_store_path() {
    local base="${ROTATION_POLICY_WARN_DIR:-${TMPDIR:-/tmp}}"
    local runid cbase cbackup
    runid=$(_policy_warn_runid) || return 1
    cbase=$(readlink -m -- "$base") || return 1
    if [[ -n "${BACKUP_PATH:-}" ]]; then
        cbackup=$(readlink -m -- "$BACKUP_PATH") || return 1
        [[ "$cbase" == "$cbackup" || "$cbase" == "${cbackup%/}"/* ]] && return 1
    fi
    echo "${cbase%/}/vmbackup-policywarn.${runid}"
}

# Whether a policy-warning store may be trusted: a directory, not a symlink to
# one, that we own and can write. vmbackup runs as root without PrivateTmp and
# the store name is predictable, so this is checked before every use.
# Args: $1 - store path
# Returns: 0 if usable, 1 otherwise
_policy_warn_store_usable() {
    [[ -d "$1" && ! -L "$1" && -O "$1" && -w "$1" ]]
}

# Report an unrecognised rotation policy once per (scope, VM) per run.
# Callers reach get_vm_rotation_policy through command substitution, whose
# subshell loses any in-memory flag, so "already reported" is a marker file in
# the per-run store, named base64 of the key in the filename-safe alphabet
# (a / cannot appear in a file name). The store and marker are created only
# once LOG_FILE is seen to grow across the log_error call: log_error's rc
# reflects its stderr echo, not the file append. Growth is a proxy, not proof,
# as a background replication subshell may append to the same log meanwhile.
# Without that receipt, or with an unusable store or marker, nothing is
# created and the next lookup reports again: degraded, never suppressed.
# Args: $1 - scope (vm|run), $2 - VM name (empty for run), $3 - message
# Returns: 0 always
_policy_warn_once() {
    local scope="$1" vm_name="$2" message="$3"
    local store name marker="" size_before="" size_after
    if store=$(_policy_warn_store_path) \
        && name=$(printf '%s' "${scope}:${vm_name}" | base64 -w0 | tr -- '+/' '-_') \
        && [[ -n "$name" ]]; then
        marker="${store}/${name}"
        # Consult only: nothing is created before the report is logged.
        _policy_warn_store_usable "$store" \
            && [[ -f "$marker" && ! -L "$marker" && -O "$marker" ]] \
            && return 0
    fi
    # stat -L: measure the file the log append writes to, even via a symlink.
    [[ -n "$marker" && -n "${LOG_FILE:-}" ]] \
        && size_before=$(stat -L -c %s -- "$LOG_FILE" 2>/dev/null)
    log_error "rotation_module.sh" "get_vm_rotation_policy" "$message"
    [[ "$size_before" =~ ^[0-9]+$ ]] || return 0
    size_after=$(stat -L -c %s -- "$LOG_FILE" 2>/dev/null)
    [[ "$size_after" =~ ^[0-9]+$ && "$size_after" -gt "$size_before" ]] || return 0
    # -p: the store already exists once this run has reported. -m gives 0700 to
    # the store alone, and only if this call creates it (parents that -p creates
    # get the umask mode); mkdir -p also succeeds on an existing symlink to a
    # directory. Hence the re-validation before the marker is written.
    # shellcheck disable=SC2174
    mkdir -p -m 0700 -- "$store" 2>/dev/null || return 0
    _policy_warn_store_usable "$store" || return 0
    # Create the marker only where nothing exists yet, never through a symlink;
    # noclobber makes the create exclusive.
    if [[ ! -e "$marker" && ! -L "$marker" ]]; then
        ( set -o noclobber; : > "$marker" ) 2>/dev/null
    fi
    return 0
}

# Get rotation policy for a VM
# Args: $1 - VM name
# Returns: Policy string (daily|weekly|monthly|accumulate|never), one line, rc 0.
#          This is the EFFECTIVE policy: an unrecognised configured value is
#          reported and replaced by _rotation_policy_safe_default.
get_vm_rotation_policy() {
    local vm_name="$1"
    
    # Validate input
    [[ -z "$vm_name" ]] && { echo "monthly"; return 0; }
    
    # Check exclusion patterns first (safely handle empty/unset array)
    local pattern
    for pattern in "${EXCLUDE_PATTERNS[@]:-}"; do
        [[ -z "$pattern" ]] && continue
        # shellcheck disable=SC2053
        if [[ "$vm_name" == $pattern ]]; then
            log_debug "rotation_module.sh" "get_vm_rotation_policy" \
                "VM '$vm_name' excluded by pattern: $pattern"
            echo "never"
            return 0
        fi
    done
    
    # Check per-VM override (safely handle unset associative array key)
    if [[ -v "VM_POLICY[$vm_name]" && -n "${VM_POLICY[$vm_name]}" ]]; then
        local _configured="${VM_POLICY[$vm_name]}"
        if is_known_rotation_policy "$_configured"; then
            echo "$_configured"
            return 0
        fi
        local _q_value _fallback
        _fallback=$(_rotation_policy_safe_default)
        printf -v _q_value '%q' "$_configured"
        _policy_warn_once "vm" "$vm_name" \
            "Unrecognised rotation policy ${_q_value} configured for VM '$vm_name'; its backups are taken under the safe default '${_fallback}'"
        echo "$_fallback"
        return 0
    fi
    
    # Return default policy
    local _default="${BACKUP_ROTATION_POLICY:-monthly}"
    if is_known_rotation_policy "$_default"; then
        log_debug "rotation_module.sh" "get_vm_rotation_policy" \
            "VM '$vm_name' using default policy: $_default"
        echo "$_default"
        return 0
    fi
    local _q_default _fallback
    _fallback=$(_rotation_policy_safe_default)
    printf -v _q_default '%q' "$_default"
    _policy_warn_once "run" "" \
        "Unrecognised default rotation policy ${_q_default} configured for this instance; it applies to every VM without a valid per-VM override or an exclusion, whose backups are taken under the safe default '${_fallback}'"
    echo "$_fallback"
    return 0
}

# Judge the rotation policy CONFIGURED for a VM, before any fallback.
# get_vm_rotation_policy replaces an unrecognised value with the safe default,
# which keeps backups running but must never license deleting them: retention
# and prune judge the raw value here and touch nothing when it is refused.
# Walks the same precedence as get_vm_rotation_policy (empty name, exclusion
# pattern, per-VM override, instance default); change the two together.
# get_current_month (vmbackup_integration.sh) repeats only the per-VM override
# test, to tell whether a VM has a policy of its own; change it with them.
# Args: $1 - VM name
# Returns: the raw configured value on stdout (no trailing newline), nothing on
#          stderr; rc 0 if known, 1 if not, 127 if is_known_rotation_policy is
#          not defined (validation unavailable). Callers append a sentinel
#          inside the capture: $(...) strips trailing newlines, which would
#          misreport a refused value such as $'weekly\n' as "weekly".
vm_configured_policy_is_known() {
    local vm_name="$1"
    local raw origin
    if [[ -z "$vm_name" ]]; then
        raw="monthly"; origin="empty_vm_name_fallback"
    else
        local pattern matched=""
        for pattern in "${EXCLUDE_PATTERNS[@]:-}"; do
            [[ -z "$pattern" ]] && continue
            # shellcheck disable=SC2053
            if [[ "$vm_name" == $pattern ]]; then
                matched="$pattern"
                break
            fi
        done
        if [[ -n "$matched" ]]; then
            raw="never"; origin="exclude_pattern:${matched}"
        elif [[ -v "VM_POLICY[$vm_name]" && -n "${VM_POLICY[$vm_name]}" ]]; then
            raw="${VM_POLICY[$vm_name]}"; origin="vm_overrides.conf"
        else
            raw="${BACKUP_ROTATION_POLICY:-monthly}"; origin="BACKUP_ROTATION_POLICY"
        fi
    fi
    local _v3p_rc
    is_known_rotation_policy "$raw" >/dev/null 2>&1
    _v3p_rc=$?
    if [[ $_v3p_rc -ne 0 ]]; then
        local _q_raw
        printf -v _q_raw '%q' "$raw"
        log_debug "rotation_module.sh" "vm_configured_policy_is_known" \
            "VM '$vm_name' configured policy ${_q_raw} (from $origin) failed validation (rc $_v3p_rc)" 2>/dev/null
    fi
    printf '%s' "$raw"
    return "$_v3p_rc"
}

# Phrase naming why a VM's rotation policy was refused, for refusal messages.
# Args: $1 - rc of vm_configured_policy_is_known
#       $2 - the raw configured value it printed
# Returns: the phrase on stdout (no trailing newline), the value rendered with
#          printf '%q' like every unrecognised-policy message
_v3_refusal_phrase() {
    local _q_value
    printf -v _q_value '%q' "$2"
    if [[ "${1:-1}" -eq 127 ]]; then
        printf '%s' "rotation policy validation is UNAVAILABLE (configured ${_q_value})"
    else
        printf '%s' "unrecognised rotation policy ${_q_value}"
    fi
}

# Get period ID for a given policy
# NOTE: Period IDs use LOCAL date (intentional — human-readable directory names).
#       DB timestamps (created_at) use UTC. Always match periods via backup_path
#       (which contains the actual directory name), never derive period_id from
#       created_at. See DATETIME_BUGS.md H2.
# Args: $1 - rotation policy
#       $2 - timestamp (optional, defaults to now)
# Returns: Period ID string (format varies by policy)
get_period_id() {
    local policy="$1"
    local timestamp="${2:-now}"
    
    case "$policy" in
        daily)
            date -d "$timestamp" +%Y%m%d
            ;;
        weekly)
            # ISO 8601 week: YYYY-Www (Monday is first day). %G (ISO week-numbering
            # year), NOT %Y (Gregorian) — at the Dec/Jan boundary %Y disagrees with
            # the %V week it labels (e.g. 2027-01-01 is ISO 2026-W53). Forward-only:
            # dirs already minted under %Y are not renamed (F-rot199).
            date -d "$timestamp" +%G-W%V
            ;;
        monthly)
            date -d "$timestamp" +%Y%m
            ;;
        accumulate)
            # Stable period_id for accumulate — used as DB key in chain_health
            # (UNIQUE(vm_name, period_id)) and in restore-point IDs.
            # Filesystem paths are NOT affected — get_vm_backup_dir() short-circuits
            # before calling get_period_id() for accumulate.
            echo "accumulate"
            ;;
        never)
            echo ""
            ;;
        *)
            log_error "rotation_module.sh" "get_period_id" \
                "Unknown rotation policy: $policy"
            echo ""
            return 1
            ;;
    esac
}

# Get full backup directory path for a VM
# Args: $1 - VM name
#       $2 - timestamp (optional, defaults to now)
# Returns: Full path to backup directory
get_vm_backup_dir() {
    local vm_name="$1"
    local timestamp="${2:-now}"
    
    # Validate input
    [[ -z "$vm_name" ]] && {
        log_warn "rotation_module.sh" "get_vm_backup_dir" "Empty vm_name supplied"
        echo ""; return 1
    }
    
    local policy=$(get_vm_rotation_policy "$vm_name")
    
    if [[ "$policy" == "never" ]]; then
        log_debug "rotation_module.sh" "get_vm_backup_dir" \
            "VM '$vm_name' has policy 'never', no backup dir"
        echo ""
        return 1
    fi
    
    local safe_name
    safe_name=$(vm_fs_name "$vm_name") || return $?
    
    # Accumulate: flat directory under VM (no period)
    if [[ "$policy" == "accumulate" ]]; then
        log_debug "rotation_module.sh" "get_vm_backup_dir" \
            "VM '$vm_name': policy=accumulate path=${BACKUP_PATH}${safe_name}"
        echo "${BACKUP_PATH}${safe_name}"
        return 0
    fi
    
    # Standard: VM/period structure (no trailing slash for consistency with legacy)
    local period_id=$(get_period_id "$policy" "$timestamp")
    log_debug "rotation_module.sh" "get_vm_backup_dir" \
        "VM '$vm_name': policy=$policy period=$period_id path=${BACKUP_PATH}${safe_name}/${period_id}"
    echo "${BACKUP_PATH}${safe_name}/${period_id}"
}

# Sanitize VM name for safe filesystem use
# R3 (UNI-011 reconcile): the lenient slug sanitize_vm_name() that used to be
# (re)defined here — 'echo "${vm_name//[^a-zA-Z0-9._-]/_}"' — has been removed.
# It silently overrode the strict REJECT-not-substitute validator from
# lib/vm_name_utils.sh whenever this module was loaded, which defeated the
# UNI-011 silent-retargeting fix. The strict validator (sourced by both
# binaries before any module) is now the single definition. Do not reintroduce
# a lenient copy here.

#################################################################################
# PERIOD BOUNDARY DETECTION
#################################################################################

# Check if we're at a period boundary (new period started)
# Args: $1 - VM name
#       $2 - stored period ID (from manifest)
#       $3 - current timestamp (optional)
# Returns: 0 if boundary crossed, 1 if same period
is_period_boundary() {
    local vm_name="$1"
    local stored_period="$2"
    local timestamp="${3:-now}"
    
    local policy
    policy=$(get_vm_rotation_policy "$vm_name")
    
    if [[ "$policy" == "accumulate" ]] || [[ "$policy" == "never" ]]; then
        # No boundaries for accumulate/never
        return 1
    fi
    
    local current_period
    current_period=$(get_period_id "$policy" "$timestamp")
    
    if [[ "$current_period" != "$stored_period" ]]; then
        log_info "rotation_module.sh" "is_period_boundary" \
            "Period boundary: $stored_period -> $current_period (VM: $vm_name)"
        return 0
    fi
    
    log_debug "rotation_module.sh" "is_period_boundary" \
        "Same period '$current_period' for VM '$vm_name' - no boundary"
    return 1
}

# Validate time progression (detect clock skew)
# Args: $1 - VM name
#       $2 - current period
#       $3 - stored period
# Returns: 0 if valid, 1 if clock skew detected
validate_time_progression() {
    local vm_name="$1"
    local current_period="$2"
    local stored_period="$3"
    
    # Empty stored period means first backup - always valid
    [[ -z "$stored_period" ]] && return 0
    
    # Lexicographic comparison works for all period formats
    if [[ "$current_period" < "$stored_period" ]]; then
        log_error "rotation_module.sh" "validate_time_progression" \
            "Clock skew detected: current=$current_period < stored=$stored_period"
        return 1
    fi
    
    return 0
}

#################################################################################
# PERIOD DIRECTORY VALIDATION
#################################################################################

# Check if a directory name is a valid period for a policy
# Args: $1 - directory name
#       $2 - policy
# Returns: 0 if valid, 1 if invalid
is_valid_period_dir() {
    local dirname="$1"
    local policy="$2"
    
    case "$policy" in
        daily)
            [[ "$dirname" =~ ^[0-9]{8}$ ]]
            ;;
        weekly)
            [[ "$dirname" =~ ^[0-9]{4}-W[0-9]{2}$ ]]
            ;;
        monthly)
            [[ "$dirname" =~ ^[0-9]{6}$ ]]
            ;;
        *)
            return 1
            ;;
    esac
}

# List all period directories for a VM, sorted newest first
# Args: $1 - VM name
# Returns: Newline-separated list of period IDs
list_vm_periods() {
    local vm_name="$1"
    local safe_name
    safe_name=$(vm_fs_name "$vm_name") || return $?
    local vm_dir="${BACKUP_PATH}${safe_name}"
    local policy=$(get_vm_rotation_policy "$vm_name")
    
    [[ ! -d "$vm_dir" ]] && return 0
    
    # List directories and filter by policy pattern in one pass
    local dir period_name
    for dir in "${vm_dir}"/*/; do
        [[ -d "$dir" ]] || continue
        period_name=$(basename "$dir")
        is_valid_period_dir "$period_name" "$policy" && echo "$period_name"
    done | sort -r
}

#################################################################################
# CHAIN ID GENERATION
#################################################################################

# Generate a unique chain ID
# Args: $1 - timestamp (optional)
# Returns: Chain ID in format chain-YYYYMMDD-HHMMSS
generate_chain_id() {
    local timestamp="${1:-now}"
    echo "chain-$(date -d "$timestamp" +%Y%m%d-%H%M%S)"
}

# Generate a unique restore point ID
# Args: $1 - VM name
#       $2 - period ID
#       $3 - chain ID
#       $4 - checkpoint number
# Returns: Restore point ID
generate_restore_point_id() {
    local vm_name="$1"
    local period_id="$2"
    local chain_id="$3"
    local checkpoint_num="$4"
    
    echo "${vm_name}:${period_id}:${chain_id}:${checkpoint_num}"
}

#################################################################################
# CHAIN ARCHIVE DIRECTORY
#################################################################################

# get_chain_archive_dir() REMOVED (B4/CLEAN-01, Q3). It produced a non-canonical
# <period>/.chain-<ts> destination that vmrestore never searches and the stub
# reaper deletes. Its only caller (archive_active_chains) now uses the shared
# canonical mover _archive_chain_files (vmbackup.sh), which writes the correct
# <period>/.archives/chain-<date>[.N] layout. Do not reintroduce a .chain-<ts>
# producer.

#################################################################################
# RETENTION HELPERS
#################################################################################

# Get retention limit for a policy
# Args: $1 - policy
# Returns: Retention limit (number of periods to keep)
get_retention_limit() {
    local policy="$1"
    
    case "$policy" in
        daily)   echo "$RETENTION_DAYS" ;;
        weekly)  echo "$RETENTION_WEEKS" ;;
        monthly) echo "$RETENTION_MONTHS" ;;
        *)       echo "0" ;;
    esac
}

# Calculate age of a period in days
# Args: $1 - period ID
#       $2 - policy
# Returns: Age in days (0 on error)
calculate_period_age() {
    local period="$1"
    local policy="$2"
    local today=$(date -u +%s)
    local period_date
    
    case "$policy" in
        daily)
            # YYYYMMDD format
            period_date=$(date -u -d "${period:0:4}-${period:4:2}-${period:6:2}" +%s 2>/dev/null) || {
                log_debug "rotation_module.sh" "calculate_period_age" "Failed to parse daily period: $period"
                echo "0"; return 1
            }
            ;;
        weekly)
            # YYYY-Www format - use Thursday of that week (ISO 8601 reference day)
            local year="${period:0:4}"
            local week="${period:6:2}"
            # 10# forces base-10: a zero-padded ISO week ("08"/"09") is an invalid
            # octal literal, so un-prefixed arithmetic errors (F-period158). Twin of
            # lib/period.sh::calculate_any_period_age — keep the two in lockstep.
            period_date=$(date -u -d "${year}-01-04 +$((10#$week - 1)) weeks" +%s 2>/dev/null) || {
                log_debug "rotation_module.sh" "calculate_period_age" "Failed to parse weekly period: $period"
                echo "0"; return 1
            }
            ;;
        monthly)
            # YYYYMM format
            period_date=$(date -u -d "${period:0:4}-${period:4:2}-01" +%s 2>/dev/null) || {
                log_debug "rotation_module.sh" "calculate_period_age" "Failed to parse monthly period: $period"
                echo "0"; return 1
            }
            ;;
        *)
            echo "0"
            return 1
            ;;
    esac

    echo $(( (today - period_date) / 86400 ))
}

#################################################################################
# POLICY VALIDATION
#################################################################################

# Check whether a string is one of the five rotation policies (OBS-09).
# The single VALIDATION predicate for the known set: membership tests call it,
# never re-implement it. Adding a policy here is not enough: everything that
# dispatches on the policy name must be updated with it, or the new name is
# mishandled there, often silently. That includes case blocks such as
# get_period_id, is_valid_period_dir, get_retention_limit, calculate_period_age
# and lib/period.sh::get_vm_periods_for_policy, and the == accumulate / == never
# tests; grep for the policy names rather than trusting this list.
# POSIX [ = ] on $1 directly, deliberately: operator config is sourced into the
# live shell, where a sourced shopt -s nocasematch makes case and [[ == ]]
# accept "Weekly", and a sourced readonly global sharing a local's name makes
# local fail and the test read the global. (Guards the comparison against
# sourced options and attributes, not against deliberate redefinition of
# commands.)
# Args: $1 - candidate; pass exactly one QUOTED argument (other counts return 1)
# Returns: 0 if known, 1 otherwise; no output
is_known_rotation_policy() {
    [ "$#" -eq 1 ] || return 1
    [ "$1" = "daily" ]      && return 0
    [ "$1" = "weekly" ]     && return 0
    [ "$1" = "monthly" ]    && return 0
    [ "$1" = "accumulate" ] && return 0
    [ "$1" = "never" ]      && return 0
    return 1
}

#################################################################################
# CONFIG EVENT LOGGING (Stub - implemented in logging_module.sh)
#################################################################################

# Stub for config event logging - will be overridden by logging module
if ! declare -f log_config_event &>/dev/null; then
    log_config_event() {
        # Stub - logging module will override
        :
    }
fi

#################################################################################
# MODULE INITIALIZATION
#################################################################################

log_debug "rotation_module.sh" "init" \
    "Rotation module v${ROTATION_MODULE_VERSION} loaded"
