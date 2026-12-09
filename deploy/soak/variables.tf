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

variable "targets" {
  description = "The droplets, keyed by name suffix: each one's size, role (logpond or loadgen), and whether it gets a data volume and its size in GiB. Volumes can only grow."
  type = map(object({
    size        = string
    role        = string
    volume      = optional(bool, false)
    volume_size = optional(number)
  }))

  # Logpond runs on the "logpond" role; the load generators are shared by
  # the targets. Keys become the droplet and volume names, so renaming one
  # replaces its droplet and volume.
  default = {
    "1kb-a"     = { size = "s-2vcpu-4gb", role = "logpond" }
    "1kb-b"     = { size = "s-2vcpu-4gb", role = "logpond" }
    "2kb-a"     = { size = "s-2vcpu-4gb", role = "logpond", volume = true, volume_size = 250 }
    "2kb-b"     = { size = "s-2vcpu-4gb", role = "logpond", volume = true, volume_size = 250 }
    "4kb-a"     = { size = "s-2vcpu-4gb", role = "logpond", volume = true, volume_size = 250 }
    "4kb-b"     = { size = "s-2vcpu-4gb", role = "logpond", volume = true, volume_size = 250 }
    "32kb-a"    = { size = "s-4vcpu-8gb", role = "logpond", volume = true, volume_size = 500 }
    "32kb-b"    = { size = "s-4vcpu-8gb", role = "logpond", volume = true, volume_size = 500 }
    "loadgen-a" = { size = "s-2vcpu-4gb", role = "loadgen" }
    "loadgen-b" = { size = "s-2vcpu-4gb", role = "loadgen" }
  }

  validation {
    condition     = alltrue([for key in keys(var.targets) : can(regex("^[a-z0-9][a-z0-9-]*$", key))])
    error_message = "Target names must be lowercase letters, digits and hyphens, starting with a letter or digit."
  }

  validation {
    condition     = alltrue([for t in values(var.targets) : contains(["logpond", "loadgen"], t.role)])
    error_message = "Each target's role must be logpond or loadgen."
  }

  validation {
    condition = alltrue([
      for t in values(var.targets) :
      t.volume_size == null ? !t.volume : (t.volume && t.volume_size >= 1 && floor(t.volume_size) == t.volume_size)
    ])
    error_message = "A target with volume = true needs a volume_size in whole GiB, and only those targets take one."
  }
}

# Replaced by targets. Kept only to stop a terraform.tfvars that still sets
# them, which Terraform would otherwise ignore with a warning.
variable "size_1kb" {
  description = "Replaced by targets."
  type        = string
  default     = null

  validation {
    condition     = var.size_1kb == null
    error_message = "size_1kb was replaced by targets: set the size of the 1kb-a and 1kb-b entries instead."
  }
}

variable "size_32kb" {
  description = "Replaced by targets."
  type        = string
  default     = null

  validation {
    condition     = var.size_32kb == null
    error_message = "size_32kb was replaced by targets: set the size of the 32kb-a and 32kb-b entries instead."
  }
}

variable "size_loadgen" {
  description = "Replaced by targets."
  type        = string
  default     = null

  validation {
    condition     = var.size_loadgen == null
    error_message = "size_loadgen was replaced by targets: set the size of the loadgen-a and loadgen-b entries instead."
  }
}

variable "volume_size" {
  description = "Replaced by targets."
  type        = number
  default     = null

  validation {
    condition     = var.volume_size == null
    error_message = "volume_size was replaced by targets: set volume_size on each entry with a volume instead."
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
