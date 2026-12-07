#!/usr/bin/env bash
set -euo pipefail
# Use the demo overlay on a disposable Compose project with the small seed.
wait_for_log() {
    local name=$1 line
    for _ in $(seq 1 40); do
        line=$(docker compose logs --no-log-prefix worker | awk -v name="$name" -v phase="$DEMO_CRASH_PHASE" '
            index($0, "\"event\": \"" name "\"") && index($0, "demo-crash-" phase) && !found++ { print }')
        if [[ $line ]]; then
            printf '%s\n' "$line"
            return
        fi
        sleep 0.25
    done
    return 1
}
if [[ $# -eq 0 ]]; then
    set -- before_transition after_commit
fi
for phase; do
    export DEMO_CRASH_PHASE=$phase
    printf '\n=== %s ===\n' "$phase"
    docker compose up -d --wait --wait-timeout 90 --force-recreate worker >&2
    docker compose exec -T api python -m tests.demo_crashes prepare "$phase"
    wait_for_log demo_reservation_paused
    docker compose exec -T api python -m tests.demo_crashes paused "$phase"
    printf '$ docker compose kill worker\n'
    docker compose kill worker
    printf '$ docker compose up -d --wait --force-recreate worker\n'
    docker compose up -d --wait --wait-timeout 90 --force-recreate worker >&2
    wait_for_log demo_broker_redelivery
    docker compose exec -T api python -m tests.demo_crashes recovered "$phase"
done
