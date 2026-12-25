#!/usr/bin/env bash
# Trigger an on-demand refresh of the Market Liquidity Monitor.
#
# Usage:
#   ./scripts/refresh_now.sh [--push] [--email] [--reason "Post-H.4.1 release"]
#   ./scripts/refresh_now.sh --remote [--email] [--reason "Quarter-end repo"] [--no-watch]

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
REPO_SLUG="msmwong/market-liquidity-dashboard"
WORKFLOW="update.yml"

REMOTE=false
PUSH=false
EMAIL=false
WATCH=true
REASON="on-demand refresh"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --remote) REMOTE=true; shift ;;
    --push) PUSH=true; shift ;;
    --email) EMAIL=true; shift ;;
    --no-watch) WATCH=false; shift ;;
    --reason) REASON="${2:-on-demand refresh}"; shift 2 ;;
    -h|--help)
      echo "Usage: $0 [--remote] [--push] [--email] [--reason \"note\"] [--no-watch]"
      exit 0
      ;;
    *) echo "Unknown option: $1" >&2; exit 1 ;;
  esac
done

if [[ "${REMOTE}" == "true" ]]; then
  echo "Dispatching ${WORKFLOW} on ${REPO_SLUG} (email=${EMAIL}, reason='${REASON}')..."
  gh workflow run "${WORKFLOW}" -R "${REPO_SLUG}" --ref main \
    -f "send_email=${EMAIL}" -f "reason=${REASON}"
  if [[ "${WATCH}" == "true" ]]; then
    sleep 5
    RUN_ID="$(gh run list -R "${REPO_SLUG}" --workflow "${WORKFLOW}" --limit 1 --json databaseId --jq '.[0].databaseId')"
    echo "Watching run ${RUN_ID}..."
    gh run watch "${RUN_ID}" -R "${REPO_SLUG}" --exit-status
  fi
  exit 0
fi

cd "${REPO_DIR}"
python3 update_dashboard.py

if [[ "${PUSH}" == "true" ]]; then
  git add data/liquidity_data.json data/weekly_email.html index.html market_liquidity_dashboard.html
  if git diff --cached --quiet; then
    echo "No data changes to commit."
  else
    git commit -m "chore(data): market liquidity refresh — ${REASON} ($(date -u +%Y-%m-%d))"
    git push origin main
  fi
fi

if [[ "${EMAIL}" == "true" ]]; then
  python3 scripts/send_email.py
fi
