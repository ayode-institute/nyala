#!/usr/bin/env bash
# © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
# SPDX-License-Identifier: MIT
#
# Licensed under the MIT License. See LICENSE in the repository root.
# https://ayode.institute
#
# Build the nyala binary into ./bin.
set -euo pipefail
cd "$(dirname "$0")"
go build -trimpath -o bin/nyala ./cmd/nyala
echo "built $(pwd)/bin/nyala"
