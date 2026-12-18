#!/usr/bin/env bash
# Runs inside the systemd scope: starts the probe child, then reports the scope's own memory.events
# (the kernel OOM killer picks the largest task, the child, so this shell survives to report it).
# Exits with the child's status (137 = SIGKILL).
"$@"
rc=$?
cg=$(sed -n 's/^0:://p' /proc/self/cgroup)
echo "wrap: child exit=$rc cgroup=$cg"
if [[ -r /sys/fs/cgroup$cg/memory.events ]]; then
  sed 's/^/wrap: memory.events: /' "/sys/fs/cgroup$cg/memory.events"
  echo "wrap: memory.peak: $(cat "/sys/fs/cgroup$cg/memory.peak" 2>/dev/null || echo absent)"
fi
exit $rc
