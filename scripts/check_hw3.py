"""Сверка рендера с расчётом ДЗ 3. Запуск через check_hw3.sh."""
import sys
from pathlib import Path

import yaml

# В CRD Prometheus встречается литерал = без кавычек (YAML 1.2).
yaml.SafeLoader.add_constructor("tag:yaml.org,2002:value", yaml.SafeLoader.construct_scalar)

root = Path(sys.argv[1])
env = sys.argv[2]
prod = env == 'prod'


def documents(name):
    with (root / f'{name}.yaml').open() as stream:
        return [d for d in yaml.safe_load_all(stream) if d]


def of_kind(items, kind):
    return [d for d in items if d['kind'] == kind]


def requests(container):
    r = container['resources']['requests']
    return int(r['cpu'].removesuffix('m')), int(r['memory'].removesuffix('Mi'))


apps = documents('apps')
deployments = of_kind(apps, 'Deployment')
assert len(deployments) == 6
assert len(of_kind(apps, 'PodDisruptionBudget')) == (6 if prod else 0)
hpa = of_kind(apps, 'HorizontalPodAutoscaler')
assert len(hpa) == int(prod)
if prod:
    scale = hpa[0]['spec']
    assert (scale['minReplicas'], scale['maxReplicas']) == (6, 9)
    assert scale['metrics'][0]['containerResource']['target']['averageUtilization'] == 60
cpu = memory = gpus = 0
for d in deployments:
    spec = d['spec']
    pod = spec['template']['spec']
    c = pod['containers'][0]
    cores, mib = requests(c)
    n = spec.get('replicas') or scale['maxReplicas']
    assert not prod or pod['topologySpreadConstraints'][0]['maxSkew'] == 1
    assert spec['template']['metadata']['annotations']['sidecar.istio.io/nativeSidecar'] == 'true'
    cpu += n * (cores + 100)
    memory += n * (mib + 128)
    gpus += n * int(c['resources']['requests'].get('nvidia.com/gpu', 0))
print(env, cpu, 'mCPU', memory, 'MiB', gpus, 'GPU')
assert (cpu, memory, gpus) == ((52500, 243456, 6) if prod else (6600, 36096, 1))
assert of_kind(documents('istio-base'), 'CustomResourceDefinition')
for name in ['istiod', 'istio-ingressgateway']:
    resources = documents(name)
    deployment, = of_kind(resources, 'Deployment')
    assert deployment['spec']['replicas'] == (3 if prod else 1)
    assert requests(deployment['spec']['template']['spec']['containers'][0]) == (
        (500, 512) if prod else (250, 256))
    if name == 'istio-ingressgateway':
        service, = of_kind(resources, 'Service')
        assert service['spec']['type'] == 'LoadBalancer'
        assert service['spec']['ports'][0]['nodePort'] == 30443
monitor = documents('monitor')
crds = {d['spec']['names']['kind'] for d in of_kind(monitor, 'CustomResourceDefinition')}
assert {'Prometheus', 'PodMonitor', 'ServiceMonitor', 'PrometheusRule'} <= crds
operator, = of_kind(monitor, 'Deployment')
assert 'operator' in operator['metadata']['name']
assert requests(operator['spec']['template']['spec']['containers'][0]) == (
    (250, 512) if prod else (100, 192))
prom, = of_kind(monitor, 'Prometheus')
assert requests(prom['spec']) == ((1500, 6144) if prod else (350, 768))
pvc = prom['spec']['storage']['volumeClaimTemplate']['spec']
assert pvc['resources']['requests']['storage'] == ('100Gi' if prod else '10Gi')
print(env, 'Istio, Prometheus Operator, CRD, Prometheus и PVC проверены')
