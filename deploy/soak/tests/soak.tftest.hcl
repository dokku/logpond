# Offline checks of the soak configuration. The provider is mocked, so
# `terraform test` needs no token and creates nothing.

mock_provider "digitalocean" {
  mock_data "digitalocean_ssh_key" {
    defaults = {
      id          = 12345
      fingerprint = "aa:bb:cc:dd:ee:ff:00:11:22:33:44:55:66:77:88:99"
    }
  }

  mock_resource "digitalocean_droplet" {
    defaults = {
      id                   = "123456"
      ipv4_address         = "203.0.113.10"
      ipv4_address_private = "10.0.0.10"
    }
  }
}

variables {
  ssh_key_name = "test-key"
}

run "defaults" {
  command = apply

  assert {
    condition = toset(keys(digitalocean_droplet.soak)) == toset([
      "1kb-a", "1kb-b", "32kb-a", "32kb-b", "loadgen-a", "loadgen-b",
    ])
    error_message = "Expected the six soak droplets."
  }

  assert {
    condition = alltrue([
      for d in digitalocean_droplet.soak :
      startswith(d.name, "logpond-") && d.region == "nyc3" && d.image == "ubuntu-26-04-x64"
    ])
    error_message = "Droplets should default to the logpond prefix, nyc3 and Ubuntu 26.04."
  }

  assert {
    condition = (
      digitalocean_droplet.soak["1kb-a"].size == "s-2vcpu-4gb" &&
      digitalocean_droplet.soak["32kb-b"].size == "s-4vcpu-8gb" &&
      digitalocean_droplet.soak["loadgen-a"].size == "s-2vcpu-4gb"
    )
    error_message = "Default droplet sizes changed."
  }

  assert {
    condition     = alltrue([for d in digitalocean_droplet.soak : d.resize_disk == false && d.user_data == null])
    error_message = "Droplets must not resize their disk or use user_data."
  }

  assert {
    condition     = alltrue([for d in digitalocean_droplet.soak : d.tags == toset(["logpond"])])
    error_message = "Every droplet should carry the prefix tag."
  }

  assert {
    condition = (
      toset([for v in digitalocean_volume.data : v.name]) == toset(["logpond-32kb-a-data", "logpond-32kb-b-data"]) &&
      alltrue([for v in digitalocean_volume.data : v.size == 500])
    )
    error_message = "Expected a 500 GiB data volume for each 32KB droplet."
  }

  assert {
    condition = (
      tostring(digitalocean_volume_attachment.data["32kb-a"].droplet_id) == digitalocean_droplet.soak["32kb-a"].id &&
      digitalocean_volume_attachment.data["32kb-a"].volume_id == digitalocean_volume.data["32kb-a"].id
    )
    error_message = "Each volume should be attached to its own 32KB droplet."
  }

  assert {
    condition     = digitalocean_firewall.soak.name == "logpond-soak" && digitalocean_firewall.soak.tags == toset(["logpond"])
    error_message = "The firewall should be logpond-soak on the logpond tag."
  }

  assert {
    condition     = length(digitalocean_firewall.soak.inbound_rule) == 4
    error_message = "Without allow_from, the firewall should not open Logpond's port."
  }

  assert {
    condition = (
      output.droplets["logpond-32kb-a"].mount == "/mnt/logpond-32kb-a-data" &&
      output.droplets["logpond-32kb-a"].volume == "logpond-32kb-a-data" &&
      output.droplets["logpond-1kb-a"].mount == "" &&
      output.droplets["logpond-loadgen-b"].role == "loadgen" &&
      output.droplets["logpond-1kb-b"].role == "logpond" &&
      output.droplets["logpond-1kb-b"].public_ipv4 == "203.0.113.10" &&
      output.droplets["logpond-1kb-b"].private_ipv4 == "10.0.0.10" &&
      output.droplets["logpond-1kb-b"].size == "s-2vcpu-4gb"
    )
    error_message = "The droplets output is missing an address, size, role or mount."
  }
}

run "options" {
  command = plan

  variables {
    prefix      = "soak2"
    region      = "sfo3"
    size_32kb   = "s-8vcpu-16gb"
    volume_size = 1000
    ssh_from    = ["198.51.100.0/24"]
    allow_from  = ["203.0.113.7/32"]
    port        = 9000
  }

  assert {
    condition = (
      digitalocean_droplet.soak["32kb-a"].name == "soak2-32kb-a" &&
      digitalocean_droplet.soak["32kb-a"].size == "s-8vcpu-16gb" &&
      digitalocean_droplet.soak["1kb-a"].size == "s-2vcpu-4gb" &&
      digitalocean_droplet.soak["1kb-a"].region == "sfo3"
    )
    error_message = "Prefix, region and per-pair sizes should apply."
  }

  assert {
    condition     = digitalocean_volume.data["32kb-b"].name == "soak2-32kb-b-data" && digitalocean_volume.data["32kb-b"].size == 1000
    error_message = "Volume name and size should follow the variables."
  }

  assert {
    condition     = digitalocean_firewall.soak.name == "soak2-soak" && length(digitalocean_firewall.soak.inbound_rule) == 5
    error_message = "allow_from should add one rule for Logpond's port."
  }

  assert {
    condition = anytrue([
      for r in digitalocean_firewall.soak.inbound_rule :
      r.port_range == "9000" && r.source_addresses == toset(["203.0.113.7/32"])
    ])
    error_message = "Logpond's port should be open to allow_from."
  }

  assert {
    condition = anytrue([
      for r in digitalocean_firewall.soak.inbound_rule :
      r.port_range == "22" && r.source_addresses == toset(["198.51.100.0/24"])
    ])
    error_message = "SSH should be open to ssh_from only."
  }
}

run "rejects_bad_prefix" {
  command = plan

  variables {
    prefix = "Logpond_1"
  }

  expect_failures = [var.prefix]
}

run "rejects_empty_ssh_from" {
  command = plan

  variables {
    ssh_from = []
  }

  expect_failures = [var.ssh_from]
}
