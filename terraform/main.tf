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

# HMAC key used by the redirector to verify rating-link tokens. The secret
# resource is managed by Terraform; the *version* (the actual key bytes)
# is added manually so the random key never lives in tfvars or state. To
# create a version after `terraform apply`:
#   openssl rand -base64 32 | gcloud secrets versions add personalization_hmac_key \
#     --project=<project_id> --data-file=-
resource "google_secret_manager_secret" "personalization_hmac_key" {
  secret_id = "personalization_hmac_key"
  replication {
    auto {}
  }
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
  # Paused 2026-05-12: superseded by the personalized daily_digest. The
  # narrative-report code paths in function/main.py and scripts/daily_report.py
  # remain intact so this can be flipped back on by setting paused = false.
  paused    = true

  pubsub_target {
    topic_name = google_pubsub_topic.news_alerts_trigger.id
    data       = base64encode("{\"mode\": \"daily_report\"}")
  }
}

# Personalized rating-driven digest. Fires before daily_report_schedule so
# the function (max_instance_count=1) has time to finish before the next job.
resource "google_cloud_scheduler_job" "daily_digest_schedule" {
  name      = "daily-digest-schedule"
  schedule  = "0 7 * * *"
  time_zone = "America/Los_Angeles"

  pubsub_target {
    topic_name = google_pubsub_topic.news_alerts_trigger.id
    data       = base64encode("{\"mode\": \"daily_digest\"}")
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
    },
    {
      name        = "topic_bucket"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Per-story topic taxonomy label (Gemini-classified): policy, product, research, business, safety, hardware, applications, social, or NULL if none fit"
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
# Personalization: subscribers, impressions, ratings
# -----------------------------------------------------------------------------
# subscribers   — who can rate (mutable; small)
# story_impressions — what was sent to whom (append-only; partitioned by sent_at)
# ratings       — explicit 3-emoji rating responses (append-only; latest-wins
#                 per (user_id, story_id, digest_id) by rated_at DESC)
#
# story_id is a stable hash of the article URL, computed identically by the
# email sender and the redirector (defined in scripts/personalization.py).
# Both impressions and ratings carry digest_id so the same story can be sent
# and re-rated across multiple digests without ambiguity.
# -----------------------------------------------------------------------------

resource "google_bigquery_table" "subscribers" {
  dataset_id          = google_bigquery_dataset.news_alerts.dataset_id
  table_id            = "subscribers"
  deletion_protection = false

  lifecycle {
    ignore_changes = [schema]
  }

  schema = jsonencode([
    {
      name        = "user_id"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "Stable opaque identifier (e.g. UUID). Never an email; safe to embed in URLs."
    },
    {
      name        = "email"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "Recipient email address. Lookup key only; never appears in URLs or tokens."
    },
    {
      name        = "status"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "active | unsubscribed"
    },
    {
      name        = "created_at"
      type        = "TIMESTAMP"
      mode        = "REQUIRED"
      description = "When the subscriber was added"
    },
    {
      name        = "updated_at"
      type        = "TIMESTAMP"
      mode        = "REQUIRED"
      description = "Last modification timestamp (e.g. status change)"
    },
    {
      name        = "display_name"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Optional friendly name for greetings/debugging"
    }
  ])
}

resource "google_bigquery_table" "story_impressions" {
  dataset_id          = google_bigquery_dataset.news_alerts.dataset_id
  table_id            = "story_impressions"
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "sent_at"
  }

  clustering = ["user_id", "story_id"]

  lifecycle {
    ignore_changes = [schema]
  }

  schema = jsonencode([
    {
      name        = "sent_at"
      type        = "TIMESTAMP"
      mode        = "REQUIRED"
      description = "When the digest containing this story was sent (partition field)"
    },
    {
      name        = "user_id"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "Recipient. References subscribers.user_id"
    },
    {
      name        = "story_id"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "Stable hash of the article URL; computed identically by sender and redirector"
    },
    {
      name        = "url"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "Full article URL (joins to article_log.url)"
    },
    {
      name        = "digest_id"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "Identifies the digest send (e.g. 'training-2026-04-27', 'daily-2026-04-28')"
    },
    {
      name        = "position"
      type        = "INT64"
      mode        = "NULLABLE"
      description = "1-indexed order within the digest, for analyzing position bias"
    },
    {
      name        = "topic_bucket"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Denormalized topic_bucket from article_log; saves a join for rating analysis"
    }
  ])
}

# article_embeddings — cached embedding vectors for article titles, used by
# the centroid scorer in build_daily_digest.py. Computed lazily at digest
# time and backfilled for historical rated URLs via
# scripts/backfill_article_embeddings.py. Model identifier is stored so
# rows from different models coexist without ambiguity.
resource "google_bigquery_table" "article_embeddings" {
  dataset_id          = google_bigquery_dataset.news_alerts.dataset_id
  table_id            = "article_embeddings"
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "embedded_at"
  }

  clustering = ["url"]

  lifecycle {
    ignore_changes = [schema]
  }

  schema = jsonencode([
    {
      name        = "url"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "Article URL (joins to article_log.url)"
    },
    {
      name        = "embedding"
      type        = "FLOAT64"
      mode        = "REPEATED"
      description = "Embedding vector of the article title (and optional snippet)"
    },
    {
      name        = "model"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "Embedding model identifier (e.g. gemini-embedding-001@768)"
    },
    {
      name        = "embedded_at"
      type        = "TIMESTAMP"
      mode        = "REQUIRED"
      description = "When this embedding was computed"
    }
  ])
}

# domain_ratings — explicit per-domain feedback ("fewer from {domain}").
# Separate from story ratings so a topic-positive/source-negative story
# isn't conflated with a neutral or negative story rating.
resource "google_bigquery_table" "domain_ratings" {
  dataset_id          = google_bigquery_dataset.news_alerts.dataset_id
  table_id            = "domain_ratings"
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "rated_at"
  }

  clustering = ["user_id", "domain"]

  lifecycle {
    ignore_changes = [schema]
  }

  schema = jsonencode([
    {
      name        = "rated_at"
      type        = "TIMESTAMP"
      mode        = "REQUIRED"
      description = "When the domain feedback was recorded (partition field)"
    },
    {
      name        = "user_id"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "Who clicked. References subscribers.user_id"
    },
    {
      name        = "domain"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "The domain the user wants fewer (or more) of"
    },
    {
      name        = "digest_id"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Digest the click came from, for analytics"
    },
    {
      name        = "story_id"
      type        = "STRING"
      mode        = "NULLABLE"
      description = "Specific story the click came from, for analytics"
    },
    {
      name        = "signal"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "down | up (currently only 'down' is exposed)"
    }
  ])
}

resource "google_bigquery_table" "ratings" {
  dataset_id          = google_bigquery_dataset.news_alerts.dataset_id
  table_id            = "ratings"
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "rated_at"
  }

  clustering = ["user_id", "story_id"]

  lifecycle {
    ignore_changes = [schema]
  }

  schema = jsonencode([
    {
      name        = "rated_at"
      type        = "TIMESTAMP"
      mode        = "REQUIRED"
      description = "When the rating was recorded (partition field)"
    },
    {
      name        = "user_id"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "Who rated. References subscribers.user_id"
    },
    {
      name        = "story_id"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "Stable hash of the article URL (joins to story_impressions.story_id)"
    },
    {
      name        = "digest_id"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "Which digest this rating responds to. Allows the same story to be re-rated across digests."
    },
    {
      name        = "rating"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "positive | neutral | negative (3-emoji scale)"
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
    personalization    = filemd5("${path.module}/../scripts/personalization.py")
    digest_common      = filemd5("${path.module}/../scripts/digest_common.py")
    build_daily_digest = filemd5("${path.module}/../scripts/build_daily_digest.py")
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
      cp ${path.module}/../scripts/personalization.py ${path.module}/.build/staging/scripts/
      cp ${path.module}/../scripts/digest_common.py ${path.module}/.build/staging/scripts/
      cp ${path.module}/../scripts/build_daily_digest.py ${path.module}/.build/staging/scripts/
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
      # Used by the daily_digest dispatch in main.py to build rating links.
      REDIRECTOR_URI = google_cloudfunctions2_function.redirector.service_config[0].uri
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
    retry_policy   = "RETRY_POLICY_DO_NOT_RETRY"
  }
}

# -----------------------------------------------------------------------------
# Redirector function (HTTP, public)
# -----------------------------------------------------------------------------
# Public HTTP endpoint that receives rating-link clicks from the email,
# verifies an HMAC token, and writes a row to the ratings table.
#
# Reuses google_storage_bucket.function_bucket for the source zip and
# google_service_account.function_sa for runtime identity (the SA already
# has bigquery.dataEditor and secretmanager.secretAccessor).
# -----------------------------------------------------------------------------

resource "null_resource" "redirector_build" {
  triggers = {
    main_py         = filemd5("${path.module}/../function_redirector/main.py")
    requirements    = filemd5("${path.module}/../function_redirector/requirements.txt")
    personalization = filemd5("${path.module}/../scripts/personalization.py")
    scripts_init    = filemd5("${path.module}/../scripts/__init__.py")
  }

  provisioner "local-exec" {
    command = <<-EOT
      rm -rf ${path.module}/.build/redirector_staging
      mkdir -p ${path.module}/.build/redirector_staging/scripts
      cp ${path.module}/../function_redirector/main.py ${path.module}/.build/redirector_staging/
      cp ${path.module}/../function_redirector/requirements.txt ${path.module}/.build/redirector_staging/
      cp ${path.module}/../scripts/__init__.py ${path.module}/.build/redirector_staging/scripts/
      cp ${path.module}/../scripts/personalization.py ${path.module}/.build/redirector_staging/scripts/
    EOT
  }
}

data "archive_file" "redirector_source" {
  type        = "zip"
  source_dir  = "${path.module}/.build/redirector_staging"
  output_path = "${path.module}/.build/redirector-source.zip"
  depends_on  = [null_resource.redirector_build]
}

resource "google_storage_bucket_object" "redirector_source" {
  name   = "redirector-source-${data.archive_file.redirector_source.output_md5}.zip"
  bucket = google_storage_bucket.function_bucket.name
  source = data.archive_file.redirector_source.output_path
}

resource "google_cloudfunctions2_function" "redirector" {
  name     = "news-alerts-redirector"
  location = var.region

  build_config {
    runtime     = "python311"
    entry_point = "main"

    source {
      storage_source {
        bucket = google_storage_bucket.function_bucket.name
        object = google_storage_bucket_object.redirector_source.name
      }
    }
  }

  service_config {
    max_instance_count    = 5
    available_memory      = "256Mi"
    available_cpu         = "0.333"
    timeout_seconds       = 30
    service_account_email = google_service_account.function_sa.email

    environment_variables = {
      GCP_PROJECT_ID              = var.project_id
      BIGQUERY_DATASET_ID         = var.bigquery_dataset_id
      PERSONALIZATION_HMAC_SECRET = google_secret_manager_secret.personalization_hmac_key.secret_id
    }
  }
}

# Allow unauthenticated public invocation — rating links are clicked by
# email recipients who don't have GCP credentials. Token verification
# inside the function is what gates writes.
resource "google_cloud_run_v2_service_iam_member" "redirector_public" {
  project  = google_cloudfunctions2_function.redirector.project
  location = google_cloudfunctions2_function.redirector.location
  name     = google_cloudfunctions2_function.redirector.name
  role     = "roles/run.invoker"
  member   = "allUsers"
}
