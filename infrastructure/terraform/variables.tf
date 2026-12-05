variable "region" {
  type    = string
  default = "us-east-1"
}
variable "instance_type" {
  type    = string
  default = "t3.medium"
  validation {
    condition     = can(regex("^t3[.]", var.instance_type))
    error_message = "Use an x86 t3 instance type for this demonstration."
  }
}
variable "disk_gib" {
  type    = number
  default = 24
  validation {
    condition     = var.disk_gib >= 16 && floor(var.disk_gib) == var.disk_gib
    error_message = "Use at least 16 whole GiB."
  }
}
variable "agent_count" {
  type    = number
  default = 0
  validation {
    condition     = var.agent_count >= 0 && var.agent_count <= 5 && floor(var.agent_count) == var.agent_count
    error_message = "Use zero to five agents."
  }
}
variable "private_agents" {
  type        = bool
  default     = false
  description = "Use private subnets and a billable NAT gateway for agents."
}
