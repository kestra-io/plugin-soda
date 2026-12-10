set -euo pipefail

# Fork and Dependabot PR runs get no federated login, so there are no BigQuery credentials and nothing to clean up.
if [ -z "${GOOGLE_APPLICATION_CREDENTIALS:-}" ]; then
  echo "GOOGLE_APPLICATION_CREDENTIALS not available, skipping"
  exit 0
fi

PROJECT_ID="kestra-unit-test"
DATASET="kestra_unit_test"

gcloud config set project "${PROJECT_ID}" >/dev/null

# Same per-run suffix as setup-unit.sh and UtilsTest.table(): only delete this run's tables.
SUFFIX=""
if [ -n "${GITHUB_RUN_ID:-}" ]; then
  SUFFIX="_${GITHUB_RUN_ID}_${GITHUB_RUN_ATTEMPT:-1}"
fi

echo "🧹 Deleting test tables from ${PROJECT_ID}:${DATASET}..."

# List of tables created in setup-unit.sh
TABLES=(
  "orderDetail${SUFFIX}"
  "territory${SUFFIX}"
)

for TABLE in "${TABLES[@]}"; do
  echo "🗑️  Deleting table ${TABLE}..."
  bq rm --project_id="${PROJECT_ID}" -f -t "${PROJECT_ID}:${DATASET}.${TABLE}" || echo "⚠️ Table ${TABLE} not found, skipping."
done

echo "✅ Test tables cleaned up successfully"
