variable "project_id" {
  description = "GCP project for the E-Wallet coursework platform."
  type        = string
  default     = "ewallet-data-ai-platform-hg26"

  validation {
    condition     = var.project_id == "ewallet-data-ai-platform-hg26"
    error_message = "R2 is locked to project ewallet-data-ai-platform-hg26."
  }
}

variable "region" {
  description = "Primary GCP region."
  type        = string
  default     = "asia-southeast1"
}

variable "zone" {
  description = "Primary development zone."
  type        = string
  default     = "asia-southeast1-b"
}

variable "data_bucket_name" {
  description = "Optional globally unique override for canonical storage."
  type        = string
  default     = null
  nullable    = true
}

variable "temporary_bucket_name" {
  description = "Optional globally unique override for temporary storage."
  type        = string
  default     = null
  nullable    = true
}

variable "subnet_cidr" {
  description = "Primary CIDR for the development platform subnet."
  type        = string
  default     = "10.20.0.0/20"
}

variable "dataproc_submitter_members" {
  description = "Optional user/group/service-account principals allowed to act as the Spark identity."
  type        = set(string)
  default     = []
}

# enable_gke, enable_vault_kms and enable_in_cluster_cd have no default on purpose. The shared
# dev state already holds GKE and Vault KMS resources; a silent false would plan their
# destruction. Set all three explicitly (terraform.tfvars.example explains the values).
variable "enable_gke" {
  description = "Manage the GKE cluster, CPU node pool and Workload Identity bindings. Required: true for the existing dev state."
  type        = bool
}

variable "enable_jenkins_vm" {
  description = "Explicitly allow creation of the billable Jenkins VM."
  type        = bool
  default     = false
}

variable "gke_deletion_protection" {
  description = "Keep the GKE cluster protected until a separate cleanup plan turns this off."
  type        = bool
  default     = true
}

variable "jenkins_deletion_protection" {
  description = "Keep the Jenkins VM protected until a separate cleanup plan turns this off."
  type        = bool
  default     = true
}

variable "gke_machine_type" {
  description = "CPU-only machine type used only when GKE is enabled."
  type        = string
  default     = "e2-standard-4"
}

variable "gke_master_authorized_cidrs" {
  description = "Administrator /32 CIDRs allowed to reach the GKE control plane when enabled."
  type        = list(string)
  default     = []
}

variable "gke_autoscaling_enabled" {
  description = "Enable the GKE cluster autoscaler. Keep false: Cloud Lab resizes the fixed-size pool."
  type        = bool
  default     = false
}

variable "gke_min_nodes" {
  description = "Minimum CPU node count when GKE is enabled."
  type        = number
  default     = 0
}

variable "gke_max_nodes" {
  description = "Maximum CPU node count when GKE is enabled."
  type        = number
  default     = 3

  validation {
    condition     = var.gke_max_nodes >= 1 && var.gke_max_nodes <= 5
    error_message = "gke_max_nodes must be between 1 and 5 for the coursework cost guardrail."
  }
}

variable "jenkins_machine_type" {
  description = "CPU-only machine type used only when Jenkins is enabled."
  type        = string
  default     = "e2-standard-2"
}

variable "enable_in_cluster_cd" {
  description = "Manage the Cloud Build identities for the in-cluster Jenkins controller. Required: false for the existing dev state (those resources exist but are not imported yet)."
  type        = bool
}

variable "enable_vault_kms" {
  description = "Manage the Vault auto-unseal key ring, key, GSA and IAM members. Required: true for the existing dev state."
  type        = bool
}
