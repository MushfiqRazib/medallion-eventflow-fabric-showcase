variable "environment" {
  type        = string
  description = "nonprod or prod. Production paths have no prefix; every other environment is prefixed with its name."
  validation {
    condition     = contains(["nonprod", "prod"], var.environment)
    error_message = "environment must be nonprod or prod."
  }
}

variable "location" {
  type    = string
  default = "westeurope"
}

variable "name_prefix" {
  type        = string
  description = "Short prefix for resource names, e.g. acmeflow."
}

variable "fabric_workspace_name" {
  type        = string
  description = "The existing Fabric workspace for this environment (one workspace per environment)."
}

variable "topics" {
  type    = list(string)
  default = ["materials", "products", "hierarchy", "content"]
}
