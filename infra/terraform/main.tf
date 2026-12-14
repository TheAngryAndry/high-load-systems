variable "environment" { type = string }
variable "zones" { type = list(string) }
variable "cpu" { type = object({ cores = number, memory = number, count = number }) }
variable "gpu" { type = object({ cores = number, memory = number, count = number }) }
variable "pg" { type = object({ cores = number, memory = number, disks = number, size = number }) }
variable "redis" { type = object({ preset = string, disk = number }) }
variable "kafka" { type = object({ preset = string, disk = number, rf = number, isr = number }) }
variable "dr" { type = object({ region = string, zone = string, network = string, flavor = string, image = string, volume_type = string, bucket = string }) }
variable "folder_id" { type = string }
variable "redis_password" {
  type      = string
  sensitive = true
}
variable "kafka_password" {
  type      = string
  sensitive = true
}
provider "yandex" { folder_id = var.folder_id }
locals {
  name  = "poker-${var.environment}"
  prod  = var.environment == "prod"
  zones = { for i, z in var.zones : z => i }
  pools = merge([for z in var.zones : { for pool, conf in { cpu = var.cpu, gpu = var.gpu } : "${pool}-${z}" => merge(conf, { zone = z, pool = pool }) }]...)
}
resource "yandex_vpc_network" "main" { name = local.name }
resource "yandex_vpc_gateway" "nat" {
  name = local.name
  shared_egress_gateway {}
}
resource "yandex_vpc_route_table" "out" {
  network_id = yandex_vpc_network.main.id
  static_route {
    destination_prefix = "0.0.0.0/0"
    gateway_id         = yandex_vpc_gateway.nat.id
  }
}
resource "yandex_vpc_subnet" "zone" {
  for_each       = local.zones
  zone           = each.key
  network_id     = yandex_vpc_network.main.id
  v4_cidr_blocks = ["10.40.${each.value}.0/24"]
  route_table_id = yandex_vpc_route_table.out.id
}
resource "yandex_vpc_security_group" "nodes" {
  network_id = yandex_vpc_network.main.id
  name       = local.name
  ingress {
    protocol       = "ANY"
    v4_cidr_blocks = ["10.40.0.0/16", "10.96.0.0/16", "10.97.0.0/16"]
  }
  ingress {
    protocol          = "TCP"
    predefined_target = "loadbalancer_healthchecks"
    from_port         = 0
    to_port           = 65535
  }
  # Единственный публичный NodePort за NLB.
  ingress {
    protocol       = "TCP"
    port           = 30443
    v4_cidr_blocks = ["0.0.0.0/0"]
  }
  egress {
    protocol       = "ANY"
    v4_cidr_blocks = ["0.0.0.0/0"]
  }
}
resource "yandex_iam_service_account" "cluster" { name = local.name }
resource "yandex_iam_service_account" "nodes" { name = "${local.name}-nodes" }
resource "yandex_resourcemanager_folder_iam_member" "access" {
  for_each  = toset(["k8s.clusters.agent", "vpc.publicAdmin", "load-balancer.admin", "container-registry.images.puller"])
  folder_id = var.folder_id
  role      = each.key
  member    = "serviceAccount:${each.key == "container-registry.images.puller" ? yandex_iam_service_account.nodes.id : yandex_iam_service_account.cluster.id}"
}
resource "yandex_kubernetes_cluster" "main" {
  depends_on              = [yandex_resourcemanager_folder_iam_member.access]
  name                    = local.name
  network_id              = yandex_vpc_network.main.id
  cluster_ipv4_range      = "10.96.0.0/16"
  service_ipv4_range      = "10.97.0.0/16"
  service_account_id      = yandex_iam_service_account.cluster.id
  node_service_account_id = yandex_iam_service_account.nodes.id
  master {
    version   = "1.32"
    public_ip = false
    dynamic "regional" {
      for_each = local.prod ? [1] : []
      content {
        region = "ru-central1"
        dynamic "location" {
          for_each = yandex_vpc_subnet.zone
          content {
            zone      = location.key
            subnet_id = location.value.id
          }
        }
      }
    }
    dynamic "zonal" {
      for_each = local.prod ? [] : [1]
      content {
        zone      = var.zones[0]
        subnet_id = yandex_vpc_subnet.zone[var.zones[0]].id
      }
    }
  }
}
resource "yandex_kubernetes_node_group" "pool" {
  for_each    = local.pools
  cluster_id  = yandex_kubernetes_cluster.main.id
  name        = each.key
  version     = "1.32"
  node_labels = { pool = each.value.pool }
  node_taints = each.value.pool == "gpu" ? ["nvidia.com/gpu=present:NoSchedule"] : []
  instance_template {
    platform_id = each.value.pool == "gpu" ? "gpu-standard-v3" : "standard-v3"
    resources {
      cores  = each.value.cores
      memory = each.value.memory
      gpus   = each.value.pool == "gpu" ? 1 : 0
    }
    dynamic "gpu_settings" {
      for_each = each.value.pool == "gpu" ? [1] : []
      content { gpu_environment = "RUNC_DRIVERS_CUDA" }
    }
    boot_disk {
      type = "network-ssd"
      size = each.value.pool == "gpu" ? 200 : 64
    }
    network_interface {
      subnet_ids         = [yandex_vpc_subnet.zone[each.value.zone].id]
      security_group_ids = [yandex_vpc_security_group.nodes.id]
      nat                = false
    }
  }
  allocation_policy {
    location { zone = each.value.zone }
  }
  scale_policy {
    fixed_scale { size = each.value.count }
  }
}
