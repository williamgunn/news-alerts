output "function_uri" {
  description = "URI of the deployed Cloud Function"
  value       = google_cloudfunctions2_function.news_alerts.service_config[0].uri
}

output "redirector_uri" {
  description = "Public URI of the rating-link redirector"
  value       = google_cloudfunctions2_function.redirector.service_config[0].uri
}

output "service_account_email" {
  description = "Email of the Cloud Function service account"
  value       = google_service_account.function_sa.email
}

output "bigquery_dataset" {
  description = "BigQuery dataset ID"
  value       = google_bigquery_dataset.news_alerts.dataset_id
}
