#!/usr/bin/env python3
"""Проверки артефактов ДЗ 2; --write обновляет только расчётные таблицы отчёта."""
import ast
import json
import math
import operator
import re
import sys
from pathlib import Path

import yaml
from jsonschema import Draft202012Validator
from openapi_spec_validator import validate

ROOT = Path(__file__).resolve().parents[1]
MODEL = json.loads((ROOT / 'docs/load-model.json').read_text())
REPORT = ROOT / 'docs/2-architecture.md'


def calc(expression, field):
    def evaluate(node):
        if isinstance(node, ast.Constant) and isinstance(node.value, (int, float)):
            return node.value
        if isinstance(node, ast.Name):
            return MODEL['workload'][node.id][field]
        if isinstance(node, ast.BinOp):
            operation = {ast.Add: operator.add, ast.Sub: operator.sub,
                         ast.Mult: operator.mul, ast.Div: operator.truediv}[type(node.op)]
            return operation(evaluate(node.left), evaluate(node.right))
        raise ValueError(f'Недопустимая формула: {expression}')
    return evaluate(ast.parse(expression, mode='eval').body)


def number(value):
    return f'{value:,.6f}'.rstrip('0').rstrip('.').replace(',', ' ')


def substituted(expression, field):
    return re.sub(r'\b[A-Z]+[15]?\b', lambda m: number(MODEL['workload'][m[0]][field]), expression)


def table(headings, rows):
    return ('| ' + ' | '.join(headings) + ' |\n| ' + ' | '.join(['---'] * len(headings)) + ' |\n'
            + ''.join('| ' + ' | '.join(str(c).replace('|', ' / ').replace('\n', ' ') for c in row)
                      + ' |\n' for row in rows))


def render():
    rows = MODEL['links']
    sections = {}
    contracts = []
    for r in rows:
        retry, no_retry = r['retry'], r['no_retry']
        protocol = r['kind'].split()[0]
        if not r['idempotency'].startswith('Нет'):
            retry = {'SQL': '40001/40P01 rollback; 08006/57014 неизвестный исход — тот же ключ',
                     'RESP/TLS': 'timeout/обрыв/BUSY',
                     'gRPC': 'UNAVAILABLE/DEADLINE_EXCEEDED; тот же request_id'}.get(protocol, retry)
            no_retry = {'SQL': '23505: проверить ключ; 23503/23514/22xxx: исправить',
                        'RESP/TLS': 'NOAUTH/WRONGTYPE/OOM',
                        'gRPC': 'INVALID_ARGUMENT/PERMISSION_DENIED/NOT_FOUND/ABORTED/FAILED_PRECONDITION/ALREADY_EXISTS; RESOURCE_EXHAUSTED после паузы'}.get(protocol, no_retry)
        contracts.append((r['id'], r['src']+' → '+r['dst'], r['kind'],
                          f"`{r['operation']}` ([файл](../{r['spec']}))", r['idempotency'], retry, no_retry))
    sections['contracts'] = table(['Связь','Откуда → куда','Протокол / тип','Операция / спецификация','Идемпотентность','Ошибки для повтора','Без повтора'], contracts)
    sections['load'] = table(['Связь','Средний RPS: расчёт','Пиковый RPS: расчёт','Что учтено'], [
        (r['id'], f"`{r['expr']}` = {substituted(r['expr'],'average')} = **{number(calc(r['expr'],'average'))}**",
         f"{substituted(r['expr'],'peak')} = **{number(calc(r['expr'],'peak'))}**",
         r['note'] or 'Операции из CONTRACTS; множители сценариев в формуле') for r in rows])
    sections['traffic'] = table(['Связь','Запрос + ответ, KB','Откуда размер','Средний MB/s','Пиковый MB/s'], [
        (r['id'], number(r['request_kb'])+' + '+number(r['response_kb']),
         'Блок резервирования 64 MB' if max(r['request_kb'],r['response_kb'])>=64000 else 'ДЗ 1 / верхняя оценка полей '+r['spec'],
         *[number(calc(r['expr'],f)*(r['request_kb']+r['response_kb'])/1000) for f in ['average','peak']]) for r in rows])
    totals = []
    for edge in range(1,22):
        group = [r for r in rows if int(re.match(r'\d+', r['id'])[0]) == edge]
        totals.append((edge, *[number(sum(calc(r['expr'],f) for r in group)) for f in ['average','peak']],
                       *[number(sum(calc(r['expr'],f)*(r['request_kb']+r['response_kb'])/1000 for r in group)) for f in ['average','peak']]))
    sections['totals'] = table(['Связь целиком','Средний RPS/msg/s','Пиковый RPS/msg/s','Средний MB/s','Пиковый MB/s'], totals)
    sections['timeouts'] = table(['Участок','Тип','Таймаут и повторы','Бюджет, ms'], [
        (r['id']+' '+r['operation'],r['kind'],
         'n=2, t=800, p≤100: 1700 ≤ 2000' if r['id'] in ('14a','14b','15a','15b') else
         f"n=1, t={r['budget_ms']}, p=0: {r['budget_ms']} ≤ {r['budget_ms']}", r['budget_ms'])
        for r in rows if not r['kind'].endswith('async')])
    return sections


def check():
    report = REPORT.read_text()
    rows = MODEL['links']
    ids = [r['id'] for r in rows]
    assert len(ids) == len(set(ids)), 'Повтор ID связи'
    assert {int(re.match(r'\d+', i)[0]) for i in ids} == set(range(1,22))
    diagram = re.search(r'```mermaid\n(.*?)\n```', report, re.S)[1]
    assert set(map(int,re.findall(r'\|"(\d+) ·',diagram))) == set(range(1,22)), 'Номера C4'
    for r in rows:
        for field in ('average','peak'):
            assert math.isfinite(calc(r['expr'],field)) and calc(r['expr'],field)>=0
        assert r['budget_ms']>0 and min(r['request_kb'],r['response_kb'])>=0
        source = (ROOT/r['spec']).read_text()
        for operation in r['operation'].split('/'):
            assert operation.split('.')[-1] in source, (r['id'], operation)
        for container in (r['src'],r['dst']):
            assert container in diagram, ('Нет контейнера',container)
    def rate(id,field):
        return calc(next(r['expr'] for r in rows if r['id']==id),field)
    for f in ('average','peak'):
        total = lambda prefix: sum(calc(r['expr'],f) for r in rows if re.match(r'\d+',r['id'])[0]==prefix)
        assert math.isclose(total('2')-total('1'),calc('PC+AC',f)), 'Входы callback не сходятся'
        assert math.isclose(rate('5d',f),rate('1ae',f)) and rate('5d',f)==rate('2ae',f)
        assert math.isclose(rate('4b',f),calc('L',f)*.1), 'Hit ratio'
        assert math.isclose(rate('6a',f)+rate('6d',f)-rate('5a',f)-rate('5e',f),calc('B+I+TI',f)), 'Внутренние команды'
    assert rate('1ae','peak') == 18200
    assert 500*4+10 == 2010 and (500+10)*132.096/1000 == 67.36896
    assert 30+100+650+100+80 == 960 and 520+20+960 == 1500
    assert 100+100+200+28000+100+100+700 == 29300
    assert 2*800+100 <= 2000
    for path in ROOT.glob('api/*.openapi.yaml'):
        api = yaml.safe_load(path.read_text())
        validate(api)
        seen = set()
        for entry in api['paths'].values():
            for operation in entry.values():
                assert operation['operationId'] not in seen
                seen.add(operation['operationId'])
                assert operation['x-scenarios'] and set(operation['x-scenarios'])<= {'S1','S2','S3','S4','S5'}
        print('OpenAPI:',path.name)
    for path in ROOT.glob('api/events/*.json'):
        schema = json.loads(path.read_text()); Draft202012Validator.check_schema(schema)
        assert 'x-scenarios:' in schema['$comment']
    for path in ROOT.glob('api/*.asyncapi.yaml'):
        api=yaml.safe_load(path.read_text())
        assert api['asyncapi']=='3.0.0' and api['channels'] and api['operations']
        for op in api['operations'].values():
            assert 'x-scenarios:' in op['description'] and op['action'] in ('send','receive')
            assert op['channel']['$ref'].split('/')[-1] in api['channels']
        # Structural check only: not a substitute for an official AsyncAPI validator.
    for path in [ROOT/'README.md', *ROOT.glob('docs/**/*.md')]:
        for target in re.findall(r'\[[^\]]*\]\(([^)]+)\)',path.read_text()):
            if target.startswith(('http:','https:','#','mailto:')): continue
            local=target.split('#')[0]
            assert (path.parent/local).exists(), (path.relative_to(ROOT),target)
    for section,expected in render().items():
        pattern=r'<!-- generated:'+section+r' -->\n(.*?)<!-- /generated:'+section+r' -->'
        found=re.search(pattern,report,re.S)
        assert found and found[1]==expected, f'Устарела таблица {section}; запустить --write'
    for directory in ('api','db','scripts'):
        for path in (ROOT/directory).rglob('*'):
            if path.is_file() and path.suffix in ('.yaml','.json','.proto','.sql','.md','.py','.sh','.txt'):
                data=path.read_text()
                assert data.endswith('\n'), ('Нет завершающего перевода строки',path)
                assert all(line==line.rstrip() for line in data.splitlines()), ('Пробелы в конце строки',path)
    print(f'OK: {len(rows)} операций на 21 связи; формулы, ссылки, таблицы и схемы согласованы.')


if __name__ == '__main__':
    if sys.argv[1:] == ['--write']:
        text=REPORT.read_text()
        for section,content in render().items():
            pattern=r'(<!-- generated:'+section+r' -->\n).*?(<!-- /generated:'+section+r' -->)'
            text,count=re.subn(pattern,lambda match:match[1]+content+match[2],text,flags=re.S)
            assert count==1, section
        REPORT.write_text(text)
    elif sys.argv[1:]:
        raise SystemExit('Использование: python3 scripts/check_hw2.py [--write]')
    check()
