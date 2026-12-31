#!/usr/bin/env bash
# © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
# SPDX-License-Identifier: MIT
#
# Licensed under the MIT License. See LICENSE in the repository root.
# https://ayode.institute
#
# smoke.sh — exercise the queue against a real mounted store.
#
# The in-memory store accepts every document name and every create, so three
# defects reached the fleet before this existed: the @ prefix the store requires,
# exclusive create on the plain path, and the document directory that must be
# created on first write. This runs the same operations against a real mount.
#
# It uses its own store root and its own worker, so it never touches a live queue.
set -euo pipefail
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
store=${NYALA_STORE_ROOT:-/home/david-ben-yaakov/eland/registry/_queue-smoke}
socket=${SASSABY_SOCKET:-/home/david-ben-yaakov/eland/.sassaby/control.sock}
export SASSABY_SOCKET="$socket"
nyala="$root/bin/nyala"
work=$(mktemp -d)
trap 'rm -rf "$work"; rm -rf "$store" 2>/dev/null || true' EXIT

if [[ ! -x "$nyala" ]]; then
    echo "smoke: build the binary first (./install.sh)" >&2
    exit 2
fi
[[ -S "$socket" ]] || { echo "FAIL: no Sassaby control socket at $socket" >&2; exit 1; }
mkdir -p "$store"
cat > "$work/handlers.json" <<JSON
[{"kind":"smoke","program":"/bin/true","ttlSeconds":30}]
JSON

fail() { echo "FAIL: $*" >&2; exit 1; }

# 1. An enqueue is durable and the documents land where the store expects them.
printf '{"n":1}' | "$nyala" enqueue --store-root "$store" --partition smoke --kind smoke --payload - >/dev/null
[[ -f "$store/queue/smoke/@state" ]] || fail "no state document at queue/smoke/@state"
[[ -f "$store/queue/smoke/@0000000000000000" ]] || fail "no item document at queue/smoke/@0000000000000000"
depth=$("$nyala" status --store-root "$store" --partition smoke --json | python3 -c 'import json,sys;print(json.load(sys.stdin)[0]["depth"])')
[[ "$depth" == "1" ]] || fail "depth $depth after enqueue"

# 2. A declared handler settles the job atomically.
settled=$("$nyala" work --store-root "$store" --handlers "$work/handlers.json" --once --partitions smoke \
    | python3 -c 'import json,sys;print(json.load(sys.stdin)["Settled"])')
[[ "$settled" == "1" ]] || fail "settled $settled, want 1"
depth=$("$nyala" status --store-root "$store" --partition smoke --json | python3 -c 'import json,sys;print(json.load(sys.stdin)[0]["depth"])')
[[ "$depth" == "0" ]] || fail "depth $depth after the worker settled the job"
[[ ! -f "$store/queue/smoke/@0000000000000000" ]] || fail "settled item document remains"

# 3. An undeclared kind is dead-lettered, and the CLI can requeue it.
"$nyala" enqueue --store-root "$store" --partition smoke --kind nobody-handles-this >/dev/null
"$nyala" work --store-root "$store" --handlers "$work/handlers.json" --once --partitions smoke >/dev/null
"$nyala" peek --store-root "$store" --partition smoke --dlq --json | grep -q 'no handler declared' \
    || fail "the undeclared kind was not dead-lettered"
"$nyala" dlq retry --store-root "$store" --partition smoke --seq 1 >/dev/null
depth=$("$nyala" status --store-root "$store" --partition smoke --json | python3 -c 'import json,sys;print(json.load(sys.stdin)[0]["depth"])')
[[ "$depth" == "1" ]] || fail "depth $depth after requeue"
"$nyala" work --store-root "$store" --handlers "$work/handlers.json" --once --partitions smoke >/dev/null
"$nyala" dlq discard --store-root "$store" --partition smoke --seq 2 >/dev/null
if "$nyala" peek --store-root "$store" --partition smoke --dlq --json | grep -q 'no handler declared'; then
    fail "the discarded dead letter remains"
fi
depth=$("$nyala" status --store-root "$store" --partition smoke --json | python3 -c 'import json,sys;print(json.load(sys.stdin)[0]["depth"])')
[[ "$depth" == "0" ]] || fail "depth $depth after discard release"

# 4. Repair reports and removes legacy unreachable item documents.
printf '%s\n' '{"id":"orphan","seq":99,"kind":"smoke"}' > "$store/queue/smoke/@0000000000000099"
"$nyala" repair --store-root "$store" --partition smoke --json | grep -q 'delete-orphan' \
    || fail "repair did not report the orphan"
[[ -f "$store/queue/smoke/@0000000000000099" ]] || fail "repair dry-run removed the orphan"
"$nyala" repair --store-root "$store" --partition smoke --apply --json >/dev/null
[[ ! -f "$store/queue/smoke/@0000000000000099" ]] || fail "repair apply left the orphan"

echo "PASS — a real mount: atomic durable enqueue, @-named documents, a declared handler settling a job, dead-letter on an undeclared kind, a CLI requeue and discard, and orphan repair"
