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
  name      = "news-alerts-schedule"
  schedule  = var.scheduler_cron
  time_zone = "Etc/UTC"

  pubsub_target {
    topic_name = google_pubsub_topic.news_alerts_trigger.id
    data       = base64encode("{\"trigger\": \"scheduled\"}")
  }
}

resource "google_cloud_scheduler_job" "daily_report_schedule" {
  name      = "daily-report-schedule"
  schedule  = "0 8 * * *"
  time_zone = "America/Los_Angeles"

  pubsub_target {
    topic_name = google_pubsub_topic.news_alerts_trigger.id
    data       = base64encode("{\"mode\": \"daily_report\"}")
  }
}

# -----------------------------------------------------------------------------
# BigQuery
# -----------------------------------------------------------------------------

resource "google_bigquery_dataset" "news_alerts" {
  dataset_id = var.bigquery_dataset_id
  location   = "US"
}


resource "google_bigquery_table" "article_log" {
  dataset_id          = google_bigquery_dataset.news_alerts.dataset_id
  table_id            = "article_log"
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "discovered_at"
  }

  # Schema may drift when new columns are added via streaming inserts
  # before Terraform applies. Ignore to avoid unnecessary replacements.
  lifecycle {
    ignore_changes = [schema]
  }

  schema = jsonencode([
    {
      name        = "discovered_at"
      type        = "TIMESTAMP"
      mode        = "REQUIRED"
      description = "When our system found this article"
    },
    {
      name        = "keyword"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "The keyword that matched"
    },
    {
      name        = "published_at"
      type        = "TIMESTAMP"
      mode        = "REQUIRED"
      description = "Article publish time from GDELT DATE field"
    },
    {
      name        = "title"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Page title (English, translated if needed)"
    },
    {
      name        = "url"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "Article URL"
    },
    {
      name        = "domain"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Cleaned domain (e.g. cnn.com)"
    },
    {
      name        = "source"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "How the article was found: ingest, backfill, etc."
    },
    {
      name        = "srclc"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Source language code from GDELT TranslationInfo (NULL = English)"
    },
    {
      name        = "exa_text"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Full article text fetched via Exa"
    },
    {
      name        = "v2_tone"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Raw V2Tone string from GDELT"
    },
    {
      name        = "v2_persons"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "V2Persons from GDELT"
    },
    {
      name        = "v2_organizations"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "V2Organizations from GDELT"
    },
    {
      name        = "v2_themes"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "V2Themes from GDELT"
    },
    {
      name        = "v2_locations"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "V2Locations from GDELT"
    },
    {
      name        = "profile"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Ingestion profile name (e.g. ai_news, ai_companies, ai_safety)"
    },
    {
      name        = "primarily_about"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Entity this article is primarily about (Gemini-classified)"
    },
    {
      name        = "entities_mentioned"
      type        = "STRING"
      mode        = "REPEATED"
      description = "All entities mentioned in this article (Gemini-classified)"
    },
    {
      name        = "topic"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Profile topic label (e.g. ai companies, ai safety)"
    }
  ])
}

resource "google_bigquery_table" "tranco_top1m" {
  dataset_id          = google_bigquery_dataset.news_alerts.dataset_id
  table_id            = "tranco_top1m"
  deletion_protection = false

  # Data loaded externally via: bq load --replace ... tranco_top1m /path/to/top-1m.csv
  # Ignore schema drift caused by bq load --replace (changes mode to NULLABLE)
  lifecycle {
    ignore_changes = [schema]
  }

  schema = jsonencode([
    {
      name        = "rank"
      type        = "INT64"
      mode        = "REQUIRED"
      description = "Tranco popularity rank (1 = most popular)"
    },
    {
      name        = "domain"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "Domain name (e.g. google.com)"
    }
  ])
}

resource "google_bigquery_table" "spike_log" {
  dataset_id          = google_bigquery_dataset.news_alerts.dataset_id
  table_id            = "spike_log"
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "fired_at"
  }

  schema = jsonencode([
    {
      name        = "keyword"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "Keyword or topic that triggered the spike alert"
    },
    {
      name        = "fired_at"
      type        = "TIMESTAMP"
      mode        = "REQUIRED"
      description = "When the spike alert was sent"
    }
  ])
}

# -----------------------------------------------------------------------------
# Google News RSS trial results
#
# Side-by-side daily Top Stories from the GDELT pipeline and the Google News
# RSS trial harness (scripts/news_rss_compare.py). Populated by daily_report
# once per day so we can tally which source produces better Top Stories.
# -----------------------------------------------------------------------------
resource "google_bigquery_table" "gnews_trial_results" {
  dataset_id          = google_bigquery_dataset.news_alerts.dataset_id
  table_id            = "gnews_trial_results"
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "report_date"
  }

  schema = jsonencode([
    {
      name        = "report_date"
      type        = "DATE"
      mode        = "REQUIRED"
      description = "Daily report date these top stories belong to"
    },
    {
      name        = "source"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "Pipeline that produced the row: 'gdelt' or 'gnews_rss'"
    },
    {
      name        = "rank"
      type        = "INT64"
      mode        = "REQUIRED"
      description = "1-indexed position within this source's Top Stories list"
    },
    {
      name        = "title"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Article headline"
    },
    {
      name        = "url"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Article URL (Google News wrapper URL for gnews_rss rows; clickable but JS-resolved)"
    },
    {
      name        = "domain"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Publisher domain"
    },
    {
      name        = "created_at"
      type        = "TIMESTAMP"
      mode        = "REQUIRED"
      description = "When this row was inserted by the daily report"
    }
  ])
}

# -----------------------------------------------------------------------------
# Media Contacts tables (one per profile)
# -----------------------------------------------------------------------------

locals {
  media_contact_profiles = toset(["ai_news", "ai_companies", "ai_safety"])
}

resource "google_bigquery_table" "media_contacts" {
  for_each = local.media_contact_profiles

  dataset_id          = google_bigquery_dataset.news_alerts.dataset_id
  table_id            = "media_contacts_${each.key}"
  deletion_protection = false

  # Allow enrichment columns to be added later without Terraform recreating the table.
  lifecycle {
    ignore_changes = [schema]
  }

  schema = jsonencode([
    {
      name        = "author_name"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "Journalist's full name as extracted from the article byline"
    },
    {
      name        = "publication"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Publication name (e.g. The Verge, Reuters)"
    },
    {
      name        = "article_url"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "URL of the most recent article seen from this journalist"
    },
    {
      name        = "article_title"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Title of the most recent article seen from this journalist"
    },
    {
      name        = "first_seen_at"
      type        = "TIMESTAMP"
      mode        = "REQUIRED"
      description = "When this journalist was first seen covering this profile topic"
    },
    {
      name        = "last_seen_at"
      type        = "TIMESTAMP"
      mode        = "REQUIRED"
      description = "When this journalist was most recently seen covering this profile topic"
    },
    {
      name        = "article_count"
      type        = "INT64"
      mode        = "REQUIRED"
      description = "Number of articles seen from this journalist on this profile topic"
    },
    {
      name        = "email"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Contact email (from enrichment)"
    },
    {
      name        = "twitter_handle"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Twitter/X handle (from enrichment)"
    },
    {
      name        = "linkedin_url"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "LinkedIn profile URL (from enrichment)"
    },
    {
      name        = "muck_rack_url"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Muck Rack profile URL (from enrichment)"
    },
    {
      name        = "bio"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Short journalist bio (from enrichment)"
    },
    {
      name        = "enriched_at"
      type        = "TIMESTAMP"
      mode        = "NULLABLE"
      description = "When this record was last enriched from external sources"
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

# Stage function code + shared modules into a single directory for the zip.
resource "null_resource" "function_build" {
  triggers = {
    main_py            = filemd5("${path.module}/../function/main.py")
    requirements       = filemd5("${path.module}/../function/requirements.txt")
    blocked_domains    = filemd5("${path.module}/../blocked_domains.py")
    news_analytics     = filemd5("${path.module}/../scripts/news_analytics.py")
    daily_report       = filemd5("${path.module}/../scripts/daily_report.py")
    feed_ingest        = filemd5("${path.module}/../scripts/feed_ingest.py")
    slack_notify       = filemd5("${path.module}/../scripts/slack_notify.py")
    postmark           = filemd5("${path.module}/../scripts/postmark.py")
    battle_card        = filemd5("${path.module}/../scripts/battle_card.py")
    article_classifier = filemd5("${path.module}/../scripts/article_classifier.py")
    news_rss_compare   = filemd5("${path.module}/../scripts/news_rss_compare.py")
    scripts_init       = filemd5("${path.module}/../scripts/__init__.py")
    curated_domains    = filemd5("${path.module}/../deduplicated_domains.csv")
    # Report profiles and keyword files — add a new entry here whenever a
    # new profile or keywords file is added so Terraform redeploys the function.
    profile_ai_news      = filemd5("${path.module}/../profiles/ai_news.toml")
    profile_ai_companies = filemd5("${path.module}/../profiles/ai_companies.toml")
    profile_ai_safety    = filemd5("${path.module}/../profiles/ai_safety.toml")
    kw_ai_news           = filemd5("${path.module}/../keywords/ai_news.txt")
    kw_ai_companies      = filemd5("${path.module}/../keywords/ai_companies.txt")
    kw_ai_safety         = filemd5("${path.module}/../keywords/ai_safety.txt")
  }

  provisioner "local-exec" {
    command = <<-EOT
      rm -rf ${path.module}/.build/staging
      mkdir -p ${path.module}/.build/staging/scripts
      mkdir -p ${path.module}/.build/staging/profiles
      mkdir -p ${path.module}/.build/staging/keywords
      cp ${path.module}/../function/main.py ${path.module}/.build/staging/
      cp ${path.module}/../function/requirements.txt ${path.module}/.build/staging/
      cp ${path.module}/../blocked_domains.py ${path.module}/.build/staging/
      cp ${path.module}/../deduplicated_domains.csv ${path.module}/.build/staging/
      cp ${path.module}/../scripts/__init__.py ${path.module}/.build/staging/scripts/
      cp ${path.module}/../scripts/news_analytics.py ${path.module}/.build/staging/scripts/
      cp ${path.module}/../scripts/daily_report.py ${path.module}/.build/staging/scripts/
      cp ${path.module}/../scripts/feed_ingest.py ${path.module}/.build/staging/scripts/
      cp ${path.module}/../scripts/slack_notify.py ${path.module}/.build/staging/scripts/
      cp ${path.module}/../scripts/postmark.py ${path.module}/.build/staging/scripts/
      cp ${path.module}/../scripts/battle_card.py ${path.module}/.build/staging/scripts/
      cp ${path.module}/../scripts/article_classifier.py ${path.module}/.build/staging/scripts/
      cp ${path.module}/../scripts/news_rss_compare.py ${path.module}/.build/staging/scripts/
      cp ${path.module}/../profiles/*.toml ${path.module}/.build/staging/profiles/
      cp ${path.module}/../keywords/*.txt ${path.module}/.build/staging/keywords/
    EOT
  }
}

data "archive_file" "function_source" {
  type        = "zip"
  source_dir  = "${path.module}/.build/staging"
  output_path = "${path.module}/.build/function-source.zip"
  depends_on  = [null_resource.function_build]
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
    timeout_seconds       = 540
    service_account_email = google_service_account.function_sa.email

    environment_variables = {
      GCP_PROJECT_ID      = var.project_id
      GCP_REGION          = var.region
      BIGQUERY_DATASET_ID = var.bigquery_dataset_id
      TARGET_KEYWORDS     = var.target_keywords
      Z_SCORE_THRESHOLD   = tostring(var.z_score_threshold)
      # Standard Google Cloud environment variables for Vertex AI
      GOOGLE_CLOUD_PROJECT  = var.project_id
      GOOGLE_CLOUD_LOCATION = var.region
    }

    secret_environment_variables {
      key        = "EXA_API_KEY"
      project_id = var.project_id
      secret     = google_secret_manager_secret.exa_api_key.secret_id
      version    = "latest"
    }

    secret_environment_variables {
      key        = "POSTMARK_FROM"
      project_id = var.project_id
      secret     = "postmark_from_address"
      version    = "latest"
    }
  }

  event_trigger {
    trigger_region = var.region
    event_type     = "google.cloud.pubsub.topic.v1.messagePublished"
    pubsub_topic   = google_pubsub_topic.news_alerts_trigger.id
  }
}
