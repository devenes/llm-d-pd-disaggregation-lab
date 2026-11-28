output "project_id" {
  description = "Google Cloud project ID."
  value       = var.project_id
}

output "region" {
  description = "Google Cloud region."
  value       = var.region
}

output "zone" {
  description = "Google Cloud zone hosting the GKE cluster."
  value       = var.zone
}

output "cluster_name" {
  description = "Provisioned GKE Standard cluster name."
  value       = google_container_cluster.primary.name
}

output "cluster_endpoint" {
  description = "GKE cluster control plane endpoint."
  value       = google_container_cluster.primary.endpoint
  sensitive   = true
}

output "namespace" {
  description = "Target Kubernetes namespace for llm-d P/D disaggregation workloads."
  value       = var.namespace
}

output "deployment_profile" {
  description = "Active hardware and NIXL transport profile."
  value       = var.deployment_profile
}

output "prefill_node_pool" {
  description = "Dedicated prefill worker node pool name."
  value       = google_container_node_pool.prefill_pool.name
}

output "decode_node_pool" {
  description = "Dedicated decode worker node pool name."
  value       = google_container_node_pool.decode_pool.name
}

output "artifact_registry_url" {
  description = "Artifact Registry base URL for container images."
  value       = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.pd_lab.repository_id}"
}

output "get_credentials_command" {
  description = "Command to configure kubectl credentials for the cluster."
  value       = "gcloud container clusters get-credentials ${google_container_cluster.primary.name} --zone ${var.zone} --project ${var.project_id}"
}

output "ui_port_forward_command" {
  description = "Command to port-forward the P/D Disaggregation Lab UI locally."
  value       = "kubectl -n ${var.namespace} port-forward svc/pd-lab-frontend 5173:8080"
}

output "backend_port_forward_command" {
  description = "Command to port-forward the Go Observer API locally."
  value       = "kubectl -n ${var.namespace} port-forward svc/pd-observer-api 8080:8080"
}
