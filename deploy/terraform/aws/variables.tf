variable "region" {
  type    = string
  default = "us-east-1"
}

variable "name" {
  type    = string
  default = "bulwark"
}

variable "size" {
  description = "Sizing profile: \"demo\" (smallest, single AZ, minutes-to-hours lifetime) or \"standard\"."
  type        = string
  default     = "demo"
  validation {
    condition     = contains(["demo", "standard"], var.size)
    error_message = "size must be demo or standard"
  }
}

variable "expires_at" {
  description = "RFC 3339 time after which the scheduled teardown workflow destroys this stack."
  type        = string
  default     = ""
}

variable "eks_public_access_cidrs" {
  description = "CIDRs allowed to reach the EKS API endpoint."
  type        = list(string)
  default     = ["0.0.0.0/0"]
}
