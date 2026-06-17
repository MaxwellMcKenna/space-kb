#!/usr/bin/env bash
# Drain the full Launch Library 2 launch corpus (2015+) past the 15 req/hr anonymous wall.
# Cache is uncounted, so each hourly budget cycle advances the frontier ~15 pages.
# Re-runs replay cached pages for free and spend fresh budget only on new pages.
# --no-spacecraft: LL2 spacecraft carry no NORAD/COSPAR (GCAT/CelesTrak own that roster),
#   so we skip the redundant walk and spend the entire budget on launches.
# Stops when a run completes the launch walk without a 429 abort, or after MAX_ATTEMPTS.
set -uo pipefail
cd /Volumes/CrucialX9/Win/space-kb
source .venv/bin/activate 2>/dev/null

MAX_ATTEMPTS=12
SLEEP_SECS=3720   # 62 min — clears the hourly budget reset with margin
prev_missions=-1

for i in $(seq 1 "$MAX_ATTEMPTS"); do
  log="data/raw/ll2_drain_${i}.log"
  echo "===================== LL2 DRAIN ATTEMPT ${i} ====================="
  python -m sources.launchlibrary2 --no-spacecraft 2>&1 | tee "$log"

  missions=$(sqlite3 data/kb.sqlite "SELECT count(*) FROM missions;" 2>/dev/null)
  echo "[drain] attempt ${i}: missions table now = ${missions}"

  if ! grep -q "walk aborted" "$log"; then
    echo "[drain] ✅ LL2 LAUNCH WALK COMPLETE on attempt ${i} (no 429 abort). Total missions=${missions}"
    break
  fi

  if [ "$missions" = "$prev_missions" ]; then
    echo "[drain] ⚠️ no progress vs previous attempt (missions=${missions}); budget likely contended. Stopping."
    break
  fi
  prev_missions="$missions"

  if [ "$i" -lt "$MAX_ATTEMPTS" ]; then
    echo "[drain] attempt ${i} hit the rate wall; sleeping ${SLEEP_SECS}s for the hourly budget reset..."
    sleep "$SLEEP_SECS"
  fi
done
echo "===================== LL2 DRAIN FINISHED ====================="
