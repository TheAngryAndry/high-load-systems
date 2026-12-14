environment = "prod"
zones       = ["ru-central1-a", "ru-central1-b", "ru-central1-d"]
cpu         = { count = 1, cores = 24, memory = 48 }
gpu         = { count = 2, cores = 28, memory = 119 }
pg          = { cores = 48, memory = 192, disks = 3, size = 7168 }
redis       = { preset = "hm3-c2-m8", disk = 32 }
kafka       = { preset = "s3-c4-m16", disk = 64, rf = 3, isr = 2 }
dr          = { region = "ru-3", zone = "ru-3b", network = "poker-dr", flavor = "pg-48-192-40", image = "Ubuntu 24.04 LTS 64-bit", volume_type = "fast.ru-3b", bucket = "hls29-poker-prod-backup" }
