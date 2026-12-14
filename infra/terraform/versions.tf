terraform {
  required_version = ">= 1.11.0"
  backend "s3" {}
  required_providers {
    yandex = {
      source  = "yandex-cloud/yandex"
      version = "0.150.0"
    }
    aws = {
      source  = "hashicorp/aws"
      version = "5.100.0"
    }
    openstack = {
      source  = "terraform-provider-openstack/openstack"
      version = "~> 3.0"
    }
  }
}
