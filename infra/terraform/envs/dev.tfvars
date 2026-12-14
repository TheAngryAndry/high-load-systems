environment = "dev"
zones       = ["ru-central1-a"]
cpu         = { count = 1, cores = 4, memory = 8 }
gpu         = { count = 1, cores = 28, memory = 119 }
pg          = { cores = 2, memory = 4, disks = 1, size = 32 }
redis       = { preset = "b3-c1-m4", disk = 8 }
kafka       = { preset = "s3-c2-m8", disk = 10, rf = 1, isr = 1 }
dr          = { region = "ru-3", zone = "ru-3b", network = "poker-dr", flavor = "pg-48-192-40", image = "Ubuntu 24.04 LTS 64-bit", volume_type = "fast.ru-3b", bucket = "hls29-poker-dev-backup" }
