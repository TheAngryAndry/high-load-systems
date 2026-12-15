resource "yandex_mdb_redis_cluster" "lobby" {
  name        = local.name
  environment = local.prod ? "PRODUCTION" : "PRESTABLE"
  network_id  = yandex_vpc_network.main.id
  tls_enabled = true
  config {
    version          = "7.2"
    password         = var.redis_password
    maxmemory_policy = "ALLKEYS_LRU"
  }
  resources {
    resource_preset_id = var.redis.preset
    disk_type_id       = "network-ssd"
    disk_size          = var.redis.disk
  }
  dynamic "host" {
    for_each = yandex_vpc_subnet.zone
    content {
      zone      = host.key
      subnet_id = host.value.id
    }
  }
}

resource "yandex_mdb_kafka_cluster" "hands" {
  name        = local.name
  environment = local.prod ? "PRODUCTION" : "PRESTABLE"
  network_id  = yandex_vpc_network.main.id
  subnet_ids  = [for s in yandex_vpc_subnet.zone : s.id]
  config {
    version       = "3.9"
    zones         = var.zones
    brokers_count = 1
    kafka {
      resources {
        resource_preset_id = var.kafka.preset
        disk_size          = var.kafka.disk
        disk_type_id       = "network-ssd"
      }
    }
  }
  topic {
    name               = "hand-closed.v1"
    partitions         = 24
    replication_factor = var.kafka.rf
    topic_config {
      retention_ms        = 604800000
      min_insync_replicas = var.kafka.isr
    }
  }
  user {
    name     = "worker"
    password = var.kafka_password
    permission {
      topic_name = "hand-closed.v1"
      role       = "ACCESS_ROLE_PRODUCER"
    }
    permission {
      topic_name = "hand-closed.v1"
      role       = "ACCESS_ROLE_CONSUMER"
    }
  }
}

data "yandex_compute_image" "ubuntu" { family = "ubuntu-2404-lts" }
resource "yandex_compute_disk" "data" {
  for_each = { for pair in setproduct(var.zones, range(var.pg.disks)) : "${pair[0]}-${pair[1]}" => pair[0] }
  zone     = each.value
  name     = "${local.name}-pg-${each.key}"
  type     = "network-ssd"
  size     = var.pg.size
  lifecycle { prevent_destroy = true }
}
resource "yandex_compute_instance" "pg" {
  for_each    = local.zones
  name        = "${local.name}-pg-${each.value}"
  platform_id = "standard-v3"
  zone        = each.key
  resources {
    cores  = var.pg.cores
    memory = var.pg.memory
  }
  boot_disk {
    initialize_params {
      image_id = data.yandex_compute_image.ubuntu.id
      size     = 40
      type     = "network-ssd"
    }
  }
  dynamic "secondary_disk" {
    for_each = range(var.pg.disks)
    content {
      disk_id     = yandex_compute_disk.data["${each.key}-${secondary_disk.value}"].id
      device_name = "pgdata${secondary_disk.value}"
    }
  }
  network_interface {
    subnet_id  = yandex_vpc_subnet.zone[each.key].id
    ip_address = "10.40.${each.value}.10"
  }
}

provider "openstack" { region = var.dr.region }
resource "openstack_blockstorage_volume_v3" "dr" {
  count             = local.prod ? var.pg.disks : 0
  name              = "${local.name}-dr-${count.index}"
  availability_zone = var.dr.zone
  volume_type       = var.dr.volume_type
  size              = var.pg.size
  lifecycle { prevent_destroy = true }
}
resource "openstack_compute_instance_v2" "dr" {
  count             = local.prod ? 1 : 0
  name              = "${local.name}-standby"
  availability_zone = var.dr.zone
  flavor_name       = var.dr.flavor
  image_name        = var.dr.image
  network { name = var.dr.network }
}
resource "openstack_compute_volume_attach_v2" "dr" {
  count       = length(openstack_blockstorage_volume_v3.dr)
  instance_id = openstack_compute_instance_v2.dr[0].id
  volume_id   = openstack_blockstorage_volume_v3.dr[count.index].id
}
provider "aws" {
  region  = var.dr.region
  profile = "selectel"
  endpoints { s3 = "https://s3.${var.dr.region}.storage.selcloud.ru" }
  s3_use_path_style           = true
  skip_credentials_validation = true
  skip_requesting_account_id  = true
  skip_region_validation      = true
  skip_metadata_api_check     = true
}
resource "aws_s3_bucket" "backup" {
  bucket = var.dr.bucket
  lifecycle { prevent_destroy = true }
}
resource "aws_s3_bucket_versioning" "backup" {
  bucket = aws_s3_bucket.backup.id
  versioning_configuration { status = "Enabled" }
}
