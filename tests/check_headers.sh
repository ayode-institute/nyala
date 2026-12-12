#!/usr/bin/env bash
# © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
# SPDX-License-Identifier: MIT
#
# Licensed under the MIT License. See LICENSE in the repository root.
# https://ayode.institute
# Verify the licence header on every source file this repository ships.
set -uo pipefail
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P) || exit 2
failures=0
while IFS= read -r file; do
    head -3 "$file" | grep -q 'SPDX-License-Identifier: MIT' || {
        echo "missing licence header: ${file#"$root"/}" >&2
        failures=$((failures + 1))
    }
done < <(find "$root" -type f \( -name '*.go' -o -name '*.sh' \) -not -path '*/.git/*')
if ((failures > 0)); then
    echo "FINDINGS: $failures file(s) without a licence header" >&2
    exit 1
fi
echo "PASS — every Go and shell file carries the licence header"
