variable "ssh_key_name" {
  description = "Name of an SSH key already in your DigitalOcean account, installed for root on every droplet."
  type        = string
}

variable "region" {
  description = "Region for the droplets and volumes."
  type        = string
  default     = "nyc3"
}

variable "prefix" {
  description = "Name prefix for every droplet, volume and the firewall, and the tag they share."
  type        = string
  default     = "logpond"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]*$", var.prefix))
    error_message = "The prefix must be lowercase letters, digits and hyphens, starting with a letter."
  }
}

variable "image" {
  description = "Droplet image. Changing it rebuilds every droplet."
  type        = string
  default     = "ubuntu-26-04-x64"
}

variable "size_1kb" {
  description = "Droplet size for the standard 1KB soak pair."
  type        = string
  default     = "s-2vcpu-4gb"
}

variable "size_32kb" {
  description = "Droplet size for the 32KB soak pair."
  type        = string
  default     = "s-4vcpu-8gb"
}

variable "size_loadgen" {
  description = "Droplet size for the load generators."
  type        = string
  default     = "s-2vcpu-4gb"
}

variable "volume_size" {
  description = "Size in GiB of the data volume on each 32KB droplet. Volumes can only grow."
  type        = number
  default     = 500

  validation {
    condition     = var.volume_size >= 1 && floor(var.volume_size) == var.volume_size
    error_message = "The volume size must be a whole number of GiB."
  }
}

variable "ssh_from" {
  description = "Address ranges allowed to SSH in. Login is by key only."
  type        = list(string)
  default     = ["0.0.0.0/0", "::/0"]

  validation {
    condition     = length(var.ssh_from) > 0
    error_message = "List at least one address range for SSH, or the droplets cannot be provisioned."
  }
}

variable "allow_from" {
  description = "Address ranges allowed to reach Logpond's port directly, for example your own address to open the UI."
  type        = list(string)
  default     = []
}

variable "port" {
  description = "Logpond's port, opened to allow_from."
  type        = number
  default     = 8080

  validation {
    condition     = var.port >= 1 && var.port <= 65535 && floor(var.port) == var.port
    error_message = "The port must be between 1 and 65535."
  }
}
