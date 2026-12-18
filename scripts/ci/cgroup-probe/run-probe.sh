#!/usr/bin/env bash
# CI probe for docs/design-memory-limits.md D8: does `systemd-run --scope -p MemoryMax` give a real
# cgroup v2 cap on this runner, and do .NET children behave under it as D8 assumes?
# Usage: run-probe.sh <probe-dir>   (the published CgroupProbe.dll)
# Writes a markdown report to $GITHUB_STEP_SUMMARY (or stdout). Caps are probe-sized, not advice.
set -uo pipefail

PROBE_DIR=$1
DLL=$PROBE_DIR/CgroupProbe.dll
WRAP=$(cd "$(dirname "$0")" && pwd)/wrap.sh
DOTNET=$(command -v dotnet)
CAP_MIB=${CAP_MIB:-512}
HARD_LIMIT_HEX=${HARD_LIMIT_HEX:-0x40000000} # 1 GiB: deliberately above the cap (D2's misconfiguration)
SUMMARY=${GITHUB_STEP_SUMMARY:-/dev/stdout}
LOGDIR=$(mktemp -d)
UID_ARGS=(--uid="$(id -u)" --gid="$(id -g)")
CHILD_ENV=(DOTNET_CLI_TELEMETRY_OPTOUT=1 DOTNET_NOLOGO=1 HOME="$HOME")

say() { echo "$*" | tee -a "$SUMMARY"; }
section() { echo; echo "::group::$*"; }
endsection() { echo "::endgroup::"; }

# ---------------------------------------------------------------- environment
section "environment"
sysd=$(systemctl --version | head -1)
cgfs=$(stat -fc %T /sys/fs/cgroup)
swap=$(swapon --show --noheadings --bytes 2>/dev/null | awk '{s+=$3} END {print s+0}')
kernel=$(uname -r)
memtotal=$(awk '/MemTotal/ {printf "%d MiB", $2/1024}' /proc/meminfo)
controllers=$(cat /sys/fs/cgroup/cgroup.controllers 2>/dev/null)
syssubtree=$(cat /sys/fs/cgroup/system.slice/cgroup.subtree_control 2>/dev/null)
dotnetver=$("$DOTNET" --version)
mycg=$(sed -n 's/^0:://p' /proc/self/cgroup)
echo "systemd: $sysd"; echo "cgroup fs: $cgfs"; echo "swap bytes: $swap"; swapon --show; free -m
echo "kernel: $kernel"; echo "controllers: $controllers"; echo "system.slice subtree_control: $syssubtree"
echo "runner cgroup: $mycg"; echo "user: $(id)"; echo "XDG_RUNTIME_DIR=${XDG_RUNTIME_DIR:-unset}"
loginctl list-sessions --no-pager 2>&1 | head; ls -ld /run/user/* 2>&1
endsection

{
  echo "## cgroup probe: $(uname -m) ($RUNNER_LABEL)"
  echo
  echo "| fact | value |"
  echo "|---|---|"
  echo "| systemd | \`$sysd\` |"
  echo "| cgroup fs (\`stat -fc %T /sys/fs/cgroup\`) | \`$cgfs\` |"
  echo "| swap | $( [[ $swap -gt 0 ]] && echo "on ($((swap >> 20)) MiB)" || echo off ) |"
  echo "| kernel | \`$kernel\` |"
  echo "| MemTotal | $memtotal |"
  echo "| root controllers | \`$controllers\` |"
  echo "| system.slice subtree_control | \`$syssubtree\` |"
  echo "| runner's own cgroup | \`$mycg\` |"
  echo "| dotnet SDK | \`$dotnetver\` |"
  echo
} >> "$SUMMARY"

# ---------------------------------------------------------------- launchers
# Each launcher is a command prefix that ends in `--`. Probe which ones work with a trivial command.
declare -A LAUNCHER
try_launcher() {
  local name=$1; shift
  section "launcher $name"
  local out rc
  out=$("$@" cat /proc/self/cgroup 2>&1); rc=$?
  echo "$out"; echo "rc=$rc"
  endsection
  local cell=${out//$'\n'/ }
  cell=${cell//|/\\|}
  echo "| \`$name\` | $rc | \`${cell:0:160}\` |" >> "$SUMMARY"
  [[ $rc -eq 0 ]] && LAUNCHER[$name]="$*"
  return $rc
}

{
  echo "### Launchers (\`<launcher> -- cat /proc/self/cgroup\`)"
  echo
  echo "| launcher | exit | output |"
  echo "|---|---|---|"
} >> "$SUMMARY"
SCOPE=(--scope --quiet -p MemoryMax=${CAP_MIB}M -p MemorySwapMax=0)
try_launcher "sudo systemd-run --scope" sudo systemd-run "${SCOPE[@]}" --
try_launcher "sudo systemd-run --scope --uid" sudo systemd-run "${SCOPE[@]}" "${UID_ARGS[@]}" --
try_launcher "sudo systemd-run --scope OOMPolicy=continue" sudo systemd-run "${SCOPE[@]}" -p OOMPolicy=continue --
try_launcher "systemd-run --user --scope" systemd-run --user "${SCOPE[@]}" --
if [[ -z ${LAUNCHER["systemd-run --user --scope"]:-} ]]; then
  # No user manager for the runner user by default; try lingering it into existence.
  sudo loginctl enable-linger "$(id -un)" && sleep 2
  export XDG_RUNTIME_DIR=/run/user/$(id -u)
  export DBUS_SESSION_BUS_ADDRESS=unix:path=$XDG_RUNTIME_DIR/bus
  try_launcher "systemd-run --user --scope (after enable-linger)" systemd-run --user "${SCOPE[@]}" --
fi
echo >> "$SUMMARY"

# ---------------------------------------------------------------- cases
{
  echo "### Cases (MemoryMax=${CAP_MIB}M, MemorySwapMax=0; probe-sized, not advice)"
  echo
  echo "| launcher | case | heap limit | expected | exit | oom_kill | TotalAvailable (MiB) | memory.max seen | last probe line |"
  echo "|---|---|---|---|---|---|---|---|---|"
} >> "$SUMMARY"

oom_kills() { awk '/^oom_kill / {print $2}' "/sys/fs/cgroup/$1/memory.events" 2>/dev/null || echo "?"; }

run_case() {
  local lname=$1 case=$2 mode=$3 expect=$4 heap=$5 wrapped=$6
  local -a launcher env=("${CHILD_ENV[@]}")
  read -r -a launcher <<< "${LAUNCHER[$lname]}"
  [[ $heap != default ]] && env+=(DOTNET_GCHeapHardLimit=$heap)
  local log=$LOGDIR/$RANDOM.log rc ook
  LAST_LOG=$log
  section "$lname / $case"
  # An unwrapped scope is gone by the time we look, so count kills in its parent slice
  # (memory.events is hierarchical): system.slice for system scopes, app.slice for --user ones.
  local slice=system.slice
  [[ $lname == *--user* ]] && slice=user.slice/user-$(id -u).slice/user@$(id -u).service/app.slice
  local before; before=$(oom_kills "$slice")
  if [[ $wrapped == yes ]]; then
    timeout 180 "${launcher[@]}" bash "$WRAP" env "${env[@]}" "$DOTNET" "$DLL" "$mode" > "$log" 2>&1; rc=$?
  else
    timeout 180 "${launcher[@]}" env "${env[@]}" "$DOTNET" "$DLL" "$mode" > "$log" 2>&1; rc=$?
  fi
  cat "$log"; echo "outer rc=$rc"
  sudo dmesg 2>/dev/null | grep -iE 'oom|killed process' | tail -3
  endsection
  ook=$(sed -n 's/^wrap: memory.events: oom_kill //p' "$log")
  if [[ -z $ook ]]; then
    local after; after=$(oom_kills "$slice")
    ook="${slice##*/} Δ $((after - before))"
  fi
  local avail mm last
  avail=$(sed -n 's/^probe: TotalAvailableMemoryBytes=[0-9]* (\([0-9]*\) MiB)/\1/p' "$log")
  mm=$(sed -n 's/^probe: .*\/memory.max = //p' "$log")
  last=$(grep '^probe:' "$log" | tail -1 | cut -c8-110)
  last=${last//|/\\|}
  # Also to the log: gh can't read a step summary.
  echo "| \`$lname\` | $case$( [[ $wrapped == yes ]] && echo ' (wrapped)') | $heap | $expect | $rc | $ook | ${avail:-?} | ${mm:-?} | \`$last\` |" | tee -a "$SUMMARY"
}

for lname in "${!LAUNCHER[@]}"; do
  wrapped=no
  [[ $lname == *OOMPolicy* ]] && wrapped=yes
  run_case "$lname" "2: info" info "avail ≈ 75% of cap" default $wrapped
  # The remaining cases allocate without bound. If the child doesn't see the cap, they would take
  # the runner down instead of reporting; without the swap cap they'd spill into the runner's swap
  # and not show what D8 needs (MemorySwapMax=0). Either way, skip them for this launcher.
  seen=$(sed -n 's/^probe: .*\/memory.max = //p' "$LAST_LOG")
  swapseen=$(sed -n 's/^probe: .*\/memory.swap.max = //p' "$LAST_LOG")
  if [[ $seen != $((CAP_MIB << 20)) || $swapseen != 0 ]]; then
    echo "| \`$lname\` | 3–5 skipped | | | | | | ${seen:-?} | child sees memory.max=${seen:-?}, memory.swap.max=${swapseen:-?}; want $((CAP_MIB << 20)) and 0 |" | tee -a "$SUMMARY"
    continue
  fi
  run_case "$lname" "3: managed" managed "exit 3 (OOM exception)" default $wrapped
  run_case "$lname" "4: native" native "exit 137 + oom_kill" default $wrapped
  run_case "$lname" "5: managed, heap limit > cap" managed "exit 137 + oom_kill" "$HARD_LIMIT_HEX" $wrapped
done

{
  echo
  echo "Control (no cgroup): \`info\` outside any scope:"
  echo
  echo '```'
  env "${CHILD_ENV[@]}" "$DOTNET" "$DLL" info 2>&1
  echo '```'
} >> "$SUMMARY"
