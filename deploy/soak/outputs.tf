# One entry per droplet, keyed by name. scripts/soak-provision.sh reads this
# with `terraform output -json droplets`. volume and mount are empty strings
# on droplets without a data volume.
output "droplets" {
  description = "Each droplet's addresses, size, role and data volume."
  value = {
    for key, d in digitalocean_droplet.soak : d.name => {
      public_ipv4  = d.ipv4_address
      private_ipv4 = d.ipv4_address_private
      size         = d.size
      role         = local.droplets[key].role
      volume       = lookup(local.volumes, key, "")
      mount        = contains(keys(local.volumes), key) ? "/mnt/${local.volumes[key]}" : ""
    }
  }
}
