#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
k8s=1.32.0
chart=deploy/poker
platform=infra/platform
terraform fmt -check -recursive infra
for dir in infra/terraform "$platform"; do
  terraform -chdir="$dir" init -backend=false -input=false
  terraform -chdir="$dir" validate
done
helm dependency build "$chart"
istio_version=1.25.3
# Индекс GCS отвечает 403. Берём все три чарта из официального архива релиза.
curl -fsSL --max-time 180 "https://github.com/istio/istio/releases/download/$istio_version/istio-$istio_version-linux-amd64.tar.gz" -o "$tmp/istio.tgz"
echo "ed0c44b65d392f5ba874c25333f51ac924cc01c395f21956ab8ec408a1a85b45  $tmp/istio.tgz" | sha256sum -c -
tar -xzf "$tmp/istio.tgz" -C "$tmp" "istio-$istio_version/manifests/charts"
istio="$tmp/istio-$istio_version/manifests/charts"
helm template istio-base "$istio/base" -n istio-system >"$tmp/istio-base.yaml"

prom_version=72.6.2
helm pull kube-prometheus-stack --repo https://prometheus-community.github.io/helm-charts \
  --version "$prom_version" --destination "$tmp"
for env in dev prod; do
  ansible-playbook -i "infra/postgres/$env.yml" infra/postgres/install.yml --syntax-check
  values="$chart/values-$env.yaml"
  helm lint "$chart" -f "$values"
  helm template poker "$chart" -f "$values" | tee "$tmp/apps.yaml" |
    kubeconform -strict -summary -kubernetes-version "$k8s" -schema-location default \
      -schema-location 'https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json'
  helm template istiod "$istio/istio-control/istio-discovery" -n istio-system \
    -f "$platform/istiod-$env.yaml" >"$tmp/istiod.yaml"
  helm template istio-ingressgateway "$istio/gateway" -n istio-ingress \
    -f "$platform/gateway-$env.yaml" >"$tmp/istio-ingressgateway.yaml"
  helm template monitoring "$tmp/kube-prometheus-stack-$prom_version.tgz" -n monitoring \
    --include-crds --kube-version "$k8s" -f "$platform/monitoring-values-$env.yaml" >"$tmp/monitor.yaml"
  python3 scripts/check_hw3.py "$tmp" "$env"
done
plantuml -tsvg -pipe <docs/diagrams/deployment.puml >"$tmp/deployment.svg"
grep -q '<svg' "$tmp/deployment.svg"
