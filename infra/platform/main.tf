variable "context" { type = string }
variable "monitoring" { type = string }
variable "environment" { type = string }

provider "helm" {
  kubernetes {
    config_path    = pathexpand("~/.kube/config")
    config_context = var.context
  }
}

locals {
  istio_repo    = "https://istio-release.storage.googleapis.com/charts"
  istio_version = "1.25.3"
}

resource "helm_release" "base" {
  name             = "istio-base"
  repository       = local.istio_repo
  chart            = "base"
  version          = local.istio_version
  namespace        = "istio-system"
  create_namespace = true
}

resource "helm_release" "istiod" {
  depends_on       = [helm_release.base]
  name             = "istiod"
  repository       = local.istio_repo
  chart            = "istiod"
  version          = local.istio_version
  namespace        = "istio-system"
  create_namespace = true
  values           = [file("${path.module}/istiod-${var.environment}.yaml")]
}

resource "helm_release" "gateway" {
  depends_on       = [helm_release.istiod]
  name             = "istio-ingressgateway"
  repository       = local.istio_repo
  chart            = "gateway"
  version          = local.istio_version
  namespace        = "istio-ingress"
  create_namespace = true
  values           = [file("${path.module}/gateway-${var.environment}.yaml")]
}

resource "helm_release" "monitoring" {
  name             = "monitoring"
  repository       = "https://prometheus-community.github.io/helm-charts"
  chart            = "kube-prometheus-stack"
  version          = "72.6.2"
  namespace        = "monitoring"
  create_namespace = true
  values           = [file("${path.module}/${var.monitoring}")]
  timeout          = 900
}
