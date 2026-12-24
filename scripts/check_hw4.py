"""Проверки связей между релизами и подготовка схем для check_hw4.sh."""
import json
import re
import subprocess
import sys
from functools import cache as memoize
from pathlib import Path

import yaml

root, env, cache = Path(sys.argv[1]), sys.argv[2], Path(sys.argv[3])
loader = getattr(yaml, 'CSafeLoader', yaml.SafeLoader)
loader.add_constructor('tag:yaml.org,2002:value', loader.construct_scalar)


def read(path):
    with path.open() as stream:
        return [d for d in yaml.load_all(stream, Loader=loader) if d]


def objects(docs, kind):
    return {d['metadata']['name']: d['spec'] for d in docs if d['kind'] == kind}


@memoize
def paths(spec):
    doc, = read(Path(spec))
    return {op['operationId']: (method.upper(), path)
            for path, methods in doc['paths'].items() for method, op in methods.items()}


def strict(node):
    if isinstance(node, dict):
        if node.get('properties') and not node.get('x-kubernetes-preserve-unknown-fields'):
            node.setdefault('additionalProperties', False)
        for child in node.values():
            strict(child)
    elif isinstance(node, list):
        for child in node:
            strict(child)


apps = read(root / 'apps.yaml')
gateway = read(root / 'istio-ingressgateway.yaml')
monitor = read(root / 'monitor.yaml')
telemetry = read(Path('deploy/telemetry/gateway.yaml'))
monitoring = [d for p in Path('monitoring').rglob('*.yaml') for d in read(p)]
argo = [d for p in Path('deploy/argocd').glob('*.yaml') for d in read(p)]
crds = monitor + read(root / 'istio-base.yaml') + read(root / 'application.yaml') + read(root / 'appproject.yaml')
metadata = json.loads((cache / 'service-v1.json').read_text())['properties']['metadata']
for crd in objects(crds, 'CustomResourceDefinition').values():
    kind = crd['names']['kind']
    for version in crd['versions']:
        api = crd['group'] + '/' + version['name']
        if not version['served'] or not any(d['kind'] == kind and d['apiVersion'] == api
                                           for d in apps + argo + telemetry + monitoring):
            continue
        schema = version['schema']['openAPIV3Schema']
        schema['properties'].update(apiVersion={'enum': [api]}, kind={'enum': [kind]}, metadata=metadata)
        strict(schema)
        filename = f"{crd['group']}_{kind.lower()}_{version['name']}.json"
        (root / 'schemas' / filename).write_text(json.dumps(schema))

# Все HTTP-операции проверяем по методу и пути, включая пути с идентификатором.
links = json.loads(Path('docs/load-model.json').read_text())['links']
routes = {}
virtual_services = objects(apps, 'VirtualService')
mapping = Path('docs/4-operations.md').read_text().split('### MAPPING', 1)[1].split('### POOL', 1)[0]
documented = set(re.findall(r'`(poker-[a-z]+/[a-z0-9-]+)`', mapping))
rendered = {f"{name}/{r['name']}" for name, vs in virtual_services.items() for r in vs['http']}
assert rendered == documented, rendered ^ documented
for name, vs in virtual_services.items():
    for route in vs['http']:
        assert route['retries'] == {'attempts': 0}
        if route['name'] == 'web':
            assert name == 'poker-edge' and route is vs['http'][-1]
            assert route['match'] == [{'method': {'exact': 'GET'}}]
            assert route['timeout'] == '2s'
            assert route['route'] == [{'destination': {'host': 'poker-ingress.poker.svc.cluster.local',
                                                       'port': {'number': 8443}}}]
        else:
            routes[route['name'].removeprefix('op-')] = (name, route)
expected = {r['id']: r for r in links if r['dst'] in ('ingress', 'gateway', 'game', 'coach', 'inference')
            and r['id'] not in ('1ad', '1ae', '2ad', '2ae', '5d')}
assert routes.keys() == expected.keys(), routes.keys() ^ expected.keys()
services = objects(apps, 'Service')
for key, link in expected.items():
    name, route = routes[key]
    target = 'poker-' + link['dst']
    assert name == ('poker-edge' if target == 'poker-ingress' else target)
    dest = route['route'][0]['destination']
    assert dest['host'] == target + '.poker.svc.cluster.local'
    assert dest['port']['number'] == services[target]['ports'][0]['port']
    timeout = None if key in ('1ac', '2ac', '5c') else f"{link['budget_ms']}ms"
    assert route.get('timeout') == timeout, key
    match, = route['match']
    if link['spec'].endswith('.yaml'):
        method, path = paths(link['spec'])[link['operation']]
        assert match['method']['exact'] == method
        uri = match['uri']
        sample = re.sub(r'\{[^}]+\}', '123', path)
        assert uri.get('exact') == sample or re.fullmatch(uri['regex'], sample), key
    else:
        service, method = link['operation'].split('.')
        assert match['uri']['exact'] == f'/poker.{service.lower()}.v1.{service}/{method}'
game = objects(apps, 'VirtualService')['poker-game']['http']
assert [r['name'] for r in game[:2]] == ['op-5e', 'op-5a']
pattern = game[0]['match'][0]['headers']['x-deadline-ms']['regex']
assert [n for n in range(501) if re.fullmatch(pattern, str(n))] == list(range(151, 451))

edge = objects(gateway, 'Deployment')['istio-ingressgateway']['template']
selector = objects(apps, 'Gateway')['poker-edge']['selector']
assert selector == telemetry[0]['spec']['selector']['matchLabels']
assert selector.items() <= edge['metadata']['labels'].items()
assert 350 in json.loads(edge['metadata']['annotations']['sidecar.istio.io/statsHistogramBuckets'])['istio']
assert any(p['name'] == 'http-envoy-prom' and p['containerPort'] == 15090
           for p in edge['spec']['containers'][0]['ports'])
prom, = objects(monitor, 'Prometheus').values()
pods = objects(monitoring, 'PodMonitor')
assert pods['poker-edge']['selector']['matchLabels'] == selector
assert {e['port'] for e in pods['poker']['podMetricsEndpoints']} == {'metrics', 'http-envoy-prom'}
# Берём порт нативного прокси из локальной инъекции тем же шаблоном, что у istiod.
for cm in read(root / 'istiod.yaml'):
    if cm['kind'] == 'ConfigMap' and cm['metadata']['name'] in ('istio', 'istio-sidecar-injector'):
        for key in ('mesh', 'config', 'values'):
            if key in cm['data']:
                (root / key).write_text(cm['data'][key])
subprocess.run([sys.argv[4], 'kube-inject', '-f', root / 'apps.yaml', '-o', root / 'injected.yaml',
                '--meshConfigFile', root / 'mesh', '--injectConfigFile', root / 'config',
                '--valuesFile', root / 'values'], check=True)
injected = objects(read(root / 'injected.yaml'), 'Deployment')
assert injected.keys() == objects(apps, 'Deployment').keys()
for d in injected.values():
    t = d['template']
    proxy, = [c for c in t['spec']['initContainers'] if c['name'] == 'istio-proxy']
    assert proxy['restartPolicy'] == 'Always'
    assert any(p['name'] == 'http-envoy-prom' and p['containerPort'] == 15090 for p in proxy['ports'])
    assert pods['poker']['selector']['matchLabels'].items() <= t['metadata']['labels'].items()
    assert {'name': 'metrics', 'containerPort': 9090} in t['spec']['containers'][0]['ports']
    assert t['metadata']['annotations']['prometheus.istio.io/merge-metrics'] == 'false'
for d in monitoring:
    prefix = {'PodMonitor': 'podMonitor', 'PrometheusRule': 'rule'}[d['kind']]
    assert prom[prefix + 'Selector']['matchLabels'].items() <= d['metadata']['labels'].items()
    assert prom[prefix + 'NamespaceSelector'] == {}
    if d['kind'] == 'PrometheusRule':
        (root / 'rules' / (d['metadata']['name'] + '.yaml')).write_text(yaml.safe_dump(d['spec']))
assert prom['alerting']['alertmanagers'][0]['name'] == 'alertmanager'
if env == 'prod':
    assert prom['retention'] == '32d' and prom['retentionSize'] == '80GB'
    assert 'replicas' not in objects(apps, 'Deployment')['poker-gateway']

projects = objects(argo, 'AppProject')
sources = {'deploy/poker': apps, 'deploy/telemetry': telemetry, 'monitoring': monitoring}
for app in objects(read(Path(f'deploy/argocd/{env}.yaml')), 'Application').values():
    project = projects[app['project']]
    src = app['source']
    assert project['sourceRepos'] == [src['repoURL']] and app['destination'] in project['destinations']
    assert app['destination']['server'] == f'https://poker-{env}.example.invalid'
    if 'helm' in src:
        assert src['helm'] == {'releaseName': 'poker', 'valueFiles': [f'values-{env}.yaml']}
        if env == 'prod':
            assert 'RespectIgnoreDifferences=true' in app['syncPolicy']['syncOptions']
            assert app['ignoreDifferences'] == [{'group': 'apps', 'kind': 'Deployment',
                                                 'name': 'poker-gateway', 'jsonPointers': ['/spec/replicas']}]
    docs = sources.pop(src['path'])
    kinds = {(d['apiVersion'].rpartition('/')[0], d['kind']) for d in docs}
    assert kinds == {(r['group'], r['kind']) for r in project['namespaceResourceWhitelist']}
    assert all(d['metadata'].get('namespace', 'poker') == app['destination']['namespace'] for d in docs)
assert not sources
print(env, len(rendered), 'маршрута, селекторы, сроки хранения и права Argo CD проверены')

# В стандартной группе kube-apiserver четыре записи с одним именем разделены по коду ответа.
for name, spec in objects(monitor, 'PrometheusRule').items():
    if name.endswith('kube-apiserver-availability.rules'):
        split = [r['expr'] for g in spec['groups'] for r in g['rules']
                 if r.get('record') == 'code_verb:apiserver_request_total:increase1h']
        assert len(split) == 4 and all('by (cluster, code, verb)' in expr for expr in split)
        assert sorted(re.search(r'code=~"([2-5]\.\.)"', expr)[1] for expr in split) == ['2..', '3..', '4..', '5..']
        name = 'apiserver'
    (root / 'rules' / (name + '.yaml')).write_text(yaml.safe_dump(spec))
