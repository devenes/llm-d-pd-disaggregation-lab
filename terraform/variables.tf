variable "project_id" {
  description = "Google Cloud project ID hosting the llm-d P/D Disaggregation Lab."
  type        = string
  default     = "your-gcp-project-id"
}

variable "region" {
  description = "Google Cloud region for VPC, Artifact Registry, and regional quotas."
  type        = string
  default     = "us-west4"
}

variable "zone" {
  description = "Primary Google Cloud zone for the zonal GKE Standard cluster."
  type        = string
  default     = "us-west4-a"
}

variable "cluster_name" {
  description = "Unique resource prefix and GKE Standard cluster name."
  type        = string
  default     = "llm-d-pd-lab"
}

variable "namespace" {
  description = "Kubernetes namespace for the llm-d P/D Disaggregation Lab."
  type        = string
  default     = "llm-d-pd-lab"
}

variable "deployment_profile" {
  description = "Hardware profile: cpu-amx-nixl-tcp (GPU fallback with 2x c3-standard-22 Intel AMX nodes + NIXL UCX TCP when GPUS_ALL_REGIONS < 2) or gpu-l4-nixl (2x g2-standard-8 NVIDIA L4 nodes when GPUS_ALL_REGIONS >= 2)."
  type        = string
  default     = "cpu-amx-nixl-tcp"

  validation {
    condition     = contains(["cpu-amx-nixl-tcp", "gpu-l4-nixl"], var.deployment_profile)
    error_message = "deployment_profile must be either cpu-amx-nixl-tcp or gpu-l4-nixl."
  }
}

variable "system_machine_type" {
  description = "Machine type for the dedicated system, router/EPP, and observability node pool."
  type        = string
  default     = "e2-standard-4"
}

variable "system_node_count" {
  description = "Number of nodes in the system node pool."
  type        = number
  default     = 1
}

variable "worker_machine_type" {
  description = "Machine type for each dedicated prefill and decode worker node pool (c3-standard-22 provides 22 vCPUs with Intel Sapphire Rapids AMX BF16; two nodes use 44/50 regional C3_CPUS)."
  type        = string
  default     = "c3-standard-22"
}

variable "prefill_node_count" {
  description = "Number of nodes in the dedicated prefill worker node pool."
  type        = number
  default     = 1
}

variable "decode_node_count" {
  description = "Number of nodes in the dedicated decode worker node pool."
  type        = number
  default     = 1
}

variable "enable_gpu_workers" {
  description = "Attach NVIDIA GPUs to the prefill and decode worker node pools (requires GPUS_ALL_REGIONS >= 2 for separate prefill and decode GPU nodes; defaults to false to support CPU AMX + NIXL UCX TCP when GPU quota is unavailable)."
  type        = bool
  default     = false
}

variable "gpu_accelerator_type" {
  description = "GPU accelerator type when enable_gpu_workers = true (e.g. nvidia-l4 or nvidia-tesla-t4)."
  type        = string
  default     = "nvidia-l4"
}

variable "gpu_driver_version" {
  description = "GKE-managed NVIDIA GPU driver version when enable_gpu_workers = true."
  type        = string
  default     = "LATEST"
}

variable "nodes_cidr" {
  description = "Primary IPv4 CIDR range for GKE worker nodes."
  type        = string
  default     = "10.14.0.0/24"
}

variable "pods_cidr" {
  description = "Secondary IPv4 CIDR range for GKE Pods."
  type        = string
  default     = "10.24.0.0/16"
}

variable "services_cidr" {
  description = "Secondary IPv4 CIDR range for GKE Services."
  type        = string
  default     = "10.34.0.0/20"
}

variable "artifact_registry_id" {
  description = "Artifact Registry Docker repository ID for custom vLLM+NIXL, backend, and frontend images."
  type        = string
  default     = "llm-d-pd-lab"
}
