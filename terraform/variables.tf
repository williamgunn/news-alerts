variable "project_id" {
  description = "GCP project ID"
  type        = string
}

variable "region" {
  description = "GCP region for resources"
  type        = string
  default     = "us-central1"
}

variable "target_keywords" {
  description = "Comma-separated keywords to track (e.g. \"inflation,tariffs,fed\")"
  type        = string
}

variable "z_score_threshold" {
  description = "Z-score threshold for spike detection"
  type        = number
  default     = 3.5
}

variable "scheduler_cron" {
  description = "Cron schedule for the Cloud Scheduler job"
  type        = string
  default     = "*/15 * * * *"
}

variable "bigquery_dataset_id" {
  description = "BigQuery dataset ID for storing baselines"
  type        = string
  default     = "news_alerts"
}

variable "history_table_id" {
  description = "BigQuery table ID for keyword history"
  type        = string
  default     = "keyword_history_15min"
}

variable "slack_webhook_url" {
  description = "Slack Incoming Webhook URL"
  type        = string
  sensitive   = true
}

variable "exa_api_key" {
  description = "Exa.ai API key"
  type        = string
  sensitive   = true
}
