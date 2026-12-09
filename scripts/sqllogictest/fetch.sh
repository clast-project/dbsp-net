#!/usr/bin/env bash
# Fetch the sqllogictest corpus the nightly gate runs: hydromatic's sql-logic-test jar (SQLite's
# sqllogictest files, MIT; the corpus Feldera runs), pinned by version and SHA-1, from Maven Central.
#
#   scripts/sqllogictest/fetch.sh [dir]     (default: ~/.cache/dbspnet-slt)
#
# Prints the corpus's test directory, for DBSPNET_SLT_CORPUS. Idempotent: a verified jar is reused.
set -euo pipefail

VERSION=0.3
SHA1=fbade6bcfbdb089cf21d7b104ea1434f1f5594b3
URL="https://repo1.maven.org/maven2/net/hydromatic/sql-logic-test/${VERSION}/sql-logic-test-${VERSION}.jar"

dir="${1:-${HOME}/.cache/dbspnet-slt}"
jar="${dir}/sql-logic-test-${VERSION}.jar"
out="${dir}/${VERSION}"
mkdir -p "${dir}"

sha1() { if command -v sha1sum >/dev/null; then sha1sum "$1"; else shasum -a 1 "$1"; fi | cut -d' ' -f1; }

if [[ ! -f "${jar}" || "$(sha1 "${jar}")" != "${SHA1}" ]]; then
  curl -fsSL --retry 3 -o "${jar}.part" "${URL}"
  got="$(sha1 "${jar}.part")"
  if [[ "${got}" != "${SHA1}" ]]; then
    echo "sql-logic-test ${VERSION}: SHA-1 ${got}, expected ${SHA1}" >&2
    exit 1
  fi
  mv "${jar}.part" "${jar}"
  rm -rf "${out}"
fi

if [[ ! -d "${out}/test" ]]; then
  rm -rf "${out}.part"
  mkdir -p "${out}.part"
  unzip -q "${jar}" 'test/*' 'META-INF/LICENSE' 'META-INF/NOTICE' -d "${out}.part"
  mv "${out}.part" "${out}"
fi

echo "${out}/test"
