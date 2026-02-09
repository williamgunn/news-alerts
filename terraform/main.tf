# -----------------------------------------------------------------------------
# Secret Manager
# -----------------------------------------------------------------------------

resource "google_secret_manager_secret" "slack_webhook" {
  secret_id = "slack_webhook_url"

  replication {
    auto {}
  }
}

resource "google_secret_manager_secret_version" "slack_webhook" {
  secret      = google_secret_manager_secret.slack_webhook.id
  secret_data = var.slack_webhook_url
}

resource "google_secret_manager_secret" "exa_api_key" {
  secret_id = "exa_api_key"

  replication {
    auto {}
  }
}

resource "google_secret_manager_secret_version" "exa_api_key" {
  secret      = google_secret_manager_secret.exa_api_key.id
  secret_data = var.exa_api_key
}

# -----------------------------------------------------------------------------
# Pub/Sub
# -----------------------------------------------------------------------------

resource "google_pubsub_topic" "news_alerts_trigger" {
  name = "news-alerts-trigger"
}

# -----------------------------------------------------------------------------
# Cloud Scheduler
# -----------------------------------------------------------------------------

resource "google_cloud_scheduler_job" "news_alerts_schedule" {
  name     = "news-alerts-schedule"
  schedule = var.scheduler_cron
  time_zone = "Etc/UTC"

  pubsub_target {
    topic_name = google_pubsub_topic.news_alerts_trigger.id
    data       = base64encode("{\"trigger\": \"scheduled\"}")
  }
}

# -----------------------------------------------------------------------------
# BigQuery
# -----------------------------------------------------------------------------

resource "google_bigquery_dataset" "news_alerts" {
  dataset_id = var.bigquery_dataset_id
  location   = "US"
}

resource "google_bigquery_table" "keyword_history" {
  dataset_id          = google_bigquery_dataset.news_alerts.dataset_id
  table_id            = var.history_table_id
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "event_timestamp"
  }

  schema = jsonencode([
    {
      name = "event_timestamp"
      type = "TIMESTAMP"
      mode = "REQUIRED"
      description = "Start time of 15-min window (UTC)"
    },
    {
      name = "keyword"
      type = "STRING"
      mode = "REQUIRED"
      description = "The keyword tracked"
    },
    {
      name = "article_count"
      type = "INT64"
      mode = "REQUIRED"
      description = "Mentions in GDELT this window"
    }
  ])
}

# -----------------------------------------------------------------------------
# Service Account & IAM
# -----------------------------------------------------------------------------

resource "google_service_account" "function_sa" {
  account_id   = "news-alerts-function"
  display_name = "News Alerts Cloud Function SA"
}

locals {
  sa_roles = [
    "roles/bigquery.jobUser",
    "roles/bigquery.dataEditor",
    "roles/bigquery.dataViewer",
    "roles/secretmanager.secretAccessor",
    "roles/logging.logWriter",
    "roles/aiplatform.user",
  ]
}

resource "google_project_iam_member" "function_sa_roles" {
  for_each = toset(local.sa_roles)

  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.function_sa.email}"
}

# -----------------------------------------------------------------------------
# Cloud Function (2nd Gen)
# -----------------------------------------------------------------------------

data "archive_file" "function_source" {
  type        = "zip"
  source_dir  = "${path.module}/../function"
  output_path = "${path.module}/.build/function-source.zip"
}

resource "google_storage_bucket" "function_bucket" {
  name                        = "${var.project_id}-news-alerts-source"
  location                    = "US"
  uniform_bucket_level_access = true
  force_destroy               = true
}

resource "google_storage_bucket_object" "function_source" {
  name   = "function-source-${data.archive_file.function_source.output_md5}.zip"
  bucket = google_storage_bucket.function_bucket.name
  source = data.archive_file.function_source.output_path
}

resource "google_cloudfunctions2_function" "news_alerts" {
  name     = "news-alerts"
  location = var.region

  build_config {
    runtime     = "python311"
    entry_point = "main"

    source {
      storage_source {
        bucket = google_storage_bucket.function_bucket.name
        object = google_storage_bucket_object.function_source.name
      }
    }
  }

  service_config {
    max_instance_count    = 1
    available_memory      = "1Gi"
    available_cpu         = "1"
    timeout_seconds       = 300
    service_account_email = google_service_account.function_sa.email

    environment_variables = {
      GCP_PROJECT_ID     = var.project_id
      GCP_REGION         = var.region
      BIGQUERY_DATASET_ID = var.bigquery_dataset_id
      HISTORY_TABLE_ID   = var.history_table_id
      TARGET_KEYWORDS    = var.target_keywords
      Z_SCORE_THRESHOLD  = tostring(var.z_score_threshold)
    }
  }

  event_trigger {
    trigger_region = var.region
    event_type     = "google.cloud.pubsub.topic.v1.messagePublished"
    pubsub_topic   = google_pubsub_topic.news_alerts_trigger.id
  }
}
