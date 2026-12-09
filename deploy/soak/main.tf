locals {
  # The six soak droplets, keyed by name suffix. Logpond runs on the
  # "logpond" role; the load generators drive the 32KB pair.
  droplets = {
    "1kb-a"     = { size = var.size_1kb, role = "logpond", volume = false }
    "1kb-b"     = { size = var.size_1kb, role = "logpond", volume = false }
    "32kb-a"    = { size = var.size_32kb, role = "logpond", volume = true }
    "32kb-b"    = { size = var.size_32kb, role = "logpond", volume = true }
    "loadgen-a" = { size = var.size_loadgen, role = "loadgen", volume = false }
    "loadgen-b" = { size = var.size_loadgen, role = "loadgen", volume = false }
  }

  # One data volume per 32KB droplet, keyed like the droplets.
  volumes = { for key, d in local.droplets : key => "${var.prefix}-${key}-data" if d.volume }

  all_addresses = ["0.0.0.0/0", "::/0"]
}

data "digitalocean_ssh_key" "soak" {
  name = var.ssh_key_name
}

resource "digitalocean_tag" "soak" {
  name = var.prefix
}

resource "digitalocean_droplet" "soak" {
  for_each = local.droplets

  name       = "${var.prefix}-${each.key}"
  region     = var.region
  size       = each.value.size
  image      = var.image
  ssh_keys   = [data.digitalocean_ssh_key.soak.id]
  tags       = [digitalocean_tag.soak.name]
  monitoring = true

  # Keep the disk at the size it was created with, so a droplet can be
  # resized up for a higher rate and back down again; a grown disk cannot
  # shrink.
  resize_disk = false

  # Host setup happens over SSH (scripts/soak-provision.sh), not user_data,
  # so changing it never rebuilds a droplet. Keys are only installed when a
  # droplet is created, so a renamed or re-uploaded key must not rebuild one
  # either.
  lifecycle {
    ignore_changes = [ssh_keys]
  }
}

# Volumes start unformatted; scripts/soak-provision.sh formats them as ext4
# and mounts each at /mnt/<volume name>. Volumes can only grow.
resource "digitalocean_volume" "data" {
  for_each = local.volumes

  name        = each.value
  region      = var.region
  size        = var.volume_size
  description = "Logpond soak test data"
  tags        = [digitalocean_tag.soak.name]
}

# Attached separately rather than with the droplet's volume_ids, so a
# rebuilt droplet gets the same volume, and its data, back.
resource "digitalocean_volume_attachment" "data" {
  for_each = local.volumes

  droplet_id = digitalocean_droplet.soak[each.key].id
  volume_id  = digitalocean_volume.data[each.key].id
}

resource "digitalocean_firewall" "soak" {
  name = "${var.prefix}-soak"
  tags = [digitalocean_tag.soak.name]

  inbound_rule {
    protocol         = "tcp"
    port_range       = "22"
    source_addresses = var.ssh_from
  }

  # Everything between the soak droplets, so load generators can reach
  # Logpond over the private network.
  inbound_rule {
    protocol    = "tcp"
    port_range  = "1-65535"
    source_tags = [digitalocean_tag.soak.name]
  }

  inbound_rule {
    protocol    = "udp"
    port_range  = "1-65535"
    source_tags = [digitalocean_tag.soak.name]
  }

  inbound_rule {
    protocol    = "icmp"
    source_tags = [digitalocean_tag.soak.name]
  }

  dynamic "inbound_rule" {
    for_each = length(var.allow_from) > 0 ? [var.port] : []

    content {
      protocol         = "tcp"
      port_range       = tostring(inbound_rule.value)
      source_addresses = var.allow_from
    }
  }

  outbound_rule {
    protocol              = "tcp"
    port_range            = "1-65535"
    destination_addresses = local.all_addresses
  }

  outbound_rule {
    protocol              = "udp"
    port_range            = "1-65535"
    destination_addresses = local.all_addresses
  }

  outbound_rule {
    protocol              = "icmp"
    destination_addresses = local.all_addresses
  }
}
