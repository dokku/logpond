terraform {
  required_version = ">= 1.5.0"

  required_providers {
    digitalocean = {
      source  = "digitalocean/digitalocean"
      version = "~> 2.111"
    }
  }
}

# The provider reads its API token from DIGITALOCEAN_TOKEN; nothing about the
# account lives in this configuration.
provider "digitalocean" {}
