# secrets/

Put your GCP service-account key here as `gcp-key.json`. It is mounted into the Spark containers
at `/home/jovyan/secrets/gcp-key.json` (read-only) and is git-ignored. NEVER commit it.

Create it once (replace PROJECT_ID):

```bash
gcloud iam service-accounts create de-assignment2 --project=PROJECT_ID
SA=de-assignment2@PROJECT_ID.iam.gserviceaccount.com
for ROLE in roles/storage.admin roles/bigquery.dataEditor roles/bigquery.jobUser; do
  gcloud projects add-iam-policy-binding PROJECT_ID --member="serviceAccount:$SA" --role="$ROLE"
done
gcloud iam service-accounts keys create secrets/gcp-key.json --iam-account=$SA
```
