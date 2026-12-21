#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
k8s=1.32.0
platform=infra/platform
chart=deploy/poker
istio=1.25.3
stack=kube-prometheus-stack-72.6.2
cache="$PWD/.cache/hw4"
mkdir -p "$cache" "$tmp/schemas" "$tmp/rules"

fetch() {
  local name=$1 url=$2
  if [[ ! -s "$cache/$name" ]]; then
    curl -fsSL --retry 2 --max-time 180 "$url" -o "$tmp/$name"
    mv "$tmp/$name" "$cache/$name"
  fi
}
terraform -chdir="$platform" fmt -check -recursive
terraform -chdir="$platform" init -backend=false -input=false -lockfile=readonly
terraform -chdir="$platform" validate
helm dependency build "$chart"

fetch istio.tgz "https://github.com/istio/istio/releases/download/$istio/istio-$istio-linux-amd64.tar.gz"
fetch "$stack.tgz" "https://github.com/prometheus-community/helm-charts/releases/download/$stack/$stack.tgz"
echo "ed0c44b65d392f5ba874c25333f51ac924cc01c395f21956ab8ec408a1a85b45  $cache/istio.tgz" | sha256sum -c -
echo "cee5bcf2091e688fb6b081f9d119143231d7f4fcd8cc32afb59cc2ae70728cd8  $cache/$stack.tgz" | sha256sum -c -
tar -xzf "$cache/istio.tgz" -C "$tmp" "istio-$istio/manifests/charts" "istio-$istio/bin/istioctl"
charts="$tmp/istio-$istio/manifests/charts"
for crd in application appproject; do
  fetch "$crd-v3.0.6.yaml" "https://raw.githubusercontent.com/argoproj/argo-cd/v3.0.6/manifests/crds/$crd-crd.yaml"
  cp "$cache/$crd-v3.0.6.yaml" "$tmp/$crd.yaml"
done

# Штатные типы из строгих схем Kubernetes. CRD извлекаются из тех же релизов, что и у платформы.
for kind in deployment-apps-v1 service-v1 horizontalpodautoscaler-autoscaling-v2 poddisruptionbudget-policy-v1; do
  fetch "$kind.json" "https://raw.githubusercontent.com/yannh/kubernetes-json-schema/master/v$k8s-standalone-strict/$kind.json"
done
render() {
  local file=$1 release=$2 dir=$3 ns=$4
  shift 4
  helm lint "$dir" -n "$ns" --kube-version "$k8s" "$@"
  helm template "$release" "$dir" -n "$ns" --kube-version "$k8s" --include-crds "$@" >"$tmp/$file.yaml"
}
for env in dev prod; do
  echo "=== $env ==="
  render apps poker "$chart" poker -f "$chart/values-$env.yaml"
  render istio-base istio-base "$charts/base" istio-system
  render istiod istiod "$charts/istio-control/istio-discovery" istio-system -f "$platform/istiod-$env.yaml"
  render istio-ingressgateway istio-ingressgateway "$charts/gateway" istio-ingress -f "$platform/gateway-$env.yaml"
  render monitor monitoring "$cache/$stack.tgz" monitoring -f "$platform/monitoring-values-$env.yaml"
  python3 scripts/check_hw3.py "$tmp" "$env"
  python3 scripts/check_hw4.py "$tmp" "$env" "$cache" "$tmp/istio-$istio/bin/istioctl"
  kubeconform -strict -summary -kubernetes-version "$k8s" \
    -schema-location "$tmp/schemas/{{.Group}}_{{.ResourceKind}}_{{.ResourceAPIVersion}}.json" \
    -schema-location "$cache/{{.ResourceKind}}{{.KindSuffix}}.json" \
    "$tmp/apps.yaml" deploy/argocd deploy/telemetry monitoring
  # У штатного apiserver одинаковые имена с непересекающимися code, проверены в Python.
  promtool check rules --lint=none "$tmp/rules/apiserver.yaml"
  promtool check rules --lint-fatal "$tmp"/rules/monitoring-*.yaml
  "$tmp/istio-$istio/bin/istioctl" validate -f "$tmp/apps.yaml" -f deploy/telemetry/gateway.yaml
done
cp scripts/hw4-promtest.yaml "$tmp/rules/tests.yaml"
promtool check rules --lint-fatal "$tmp"/rules/poker-*.yaml
promtool test rules "$tmp/rules/tests.yaml"
