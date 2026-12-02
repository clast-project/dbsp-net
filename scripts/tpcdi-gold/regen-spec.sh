#!/usr/bin/env bash
# Regenerate the TPC-DI gate's deploy spec (src/DbspNet.Benchmarks/Baselines/tpcdi-spec.json) from
# ivm-bench's dbt project at the gate's pinned commit (the baseline's `ivmBenchCommit`), the way
# ivm-bench's dbt-server builds the program it deploys to DbspNet:
#
#   regen-spec.sh [out.json]
#
# ivm-bench generates its dbt models with sql_catalog (SQLGlot), and the dbspnet project reads the
# feldera project's models, so this generates the models first, then runs dbt_to_program.py.
# Needs python3 and network access (a throwaway venv with ivm-bench's pinned sqlglot).
set -euo pipefail

root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
baseline="$root/src/DbspNet.Benchmarks/Baselines/tpcdi-gold.json"
out=${1:-$root/src/DbspNet.Benchmarks/Baselines/tpcdi-spec.json}
commit=$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["ivmBenchCommit"])' "$baseline")
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

git init -q "$work/ivm-bench"
git -C "$work/ivm-bench" fetch -q --depth 1 https://github.com/openivm/ivm-bench.git "$commit"
git -C "$work/ivm-bench" -c advice.detachedHead=false checkout -q FETCH_HEAD
containers="$work/ivm-bench/src/containers"

python3 -m venv "$work/venv"
sqlglot=$(grep -E '^sqlglot==' "$containers/dbt-server/requirements.txt")
"$work/venv/bin/pip" install -q --disable-pip-version-check pyyaml jinja2 "$sqlglot"

(cd "$containers" && PYTHONPATH=. "$work/venv/bin/python" -m sql_catalog generate --all > /dev/null)
(cd "$containers/dbt-server" && PYTHONPATH=..:. "$work/venv/bin/python" services/dbt_to_program.py dbt-projects/dbspnet) > "$out"
python3 - "$out" "$commit" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
print(f"{sys.argv[1]}: {len(d['program'])} statements, {len(d['outputs'])} views, {len(d['inputs'])} inputs, "
      f"{len(d['output_bindings'])} written (ivm-bench {sys.argv[2][:7]})")
PY
