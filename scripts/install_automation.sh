#!/usr/bin/env bash
# Install local automation matching GitHub Actions cadence:
#   - Daily Tue-Sat 08:00 HKT (00:00 UTC) data refresh
#   - Weekly Monday 08:00 HKT (00:00 UTC) data refresh + email digest
#
# Usage: ./scripts/install_automation.sh [--cron | --dry-run | --uninstall] [--push] [--email]

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
RUNNER="${REPO_DIR}/scripts/run_update.sh"

FLAGS=""
EMAIL_FLAG=""
UNINSTALL=false
DRY_RUN=false

for arg in "$@"; do
  case "$arg" in
    --cron) ;;
    --push) FLAGS="${FLAGS} --push" ;;
    --email) EMAIL_FLAG=" --email" ;;
    --uninstall) UNINSTALL=true ;;
    --dry-run) DRY_RUN=true ;;
    -h|--help) echo "Usage: $0 [--cron] [--push] [--email] [--dry-run] [--uninstall]"; exit 0 ;;
    *) echo "Unknown option: $arg" >&2; exit 1 ;;
  esac
done

MARKER_DAILY="# market-liquidity-dashboard-daily"
MARKER_WEEKLY="# market-liquidity-dashboard-weekly"

if [[ "${UNINSTALL}" == "true" ]]; then
  (crontab -l 2>/dev/null || true) | grep -v "${MARKER_DAILY}" | grep -v "${MARKER_WEEKLY}" | crontab -
  echo "Removed Market Liquidity Monitor cron jobs."
  exit 0
fi

LINE_DAILY="0 0 * * 2-6 ${RUNNER}${FLAGS} ${MARKER_DAILY}"
LINE_WEEKLY="0 0 * * 1 ${RUNNER}${FLAGS}${EMAIL_FLAG} ${MARKER_WEEKLY}"

if [[ "${DRY_RUN}" == "true" ]]; then
  echo "Would install crontab entries (UTC; 00:00 UTC = 08:00 HKT):"
  echo "  ${LINE_DAILY}"
  echo "  ${LINE_WEEKLY}"
  exit 0
fi

(
  (crontab -l 2>/dev/null || true) | grep -v "${MARKER_DAILY}" | grep -v "${MARKER_WEEKLY}"
  echo "${LINE_DAILY}"
  echo "${LINE_WEEKLY}"
) | crontab -
echo "Installed Market Liquidity Monitor cron entries (Tue-Sat refresh, Mon refresh+email at 00:00 UTC / 08:00 HKT)."
