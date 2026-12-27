#!/usr/bin/env python3
"""Zoek functies die vanuit Home Assistant nooit bereikt worden.

Naamgebaseerd en voorzichtig: een functie telt als levend zodra haar naam
ergens in levende code voorkomt (ook als tekst). Standaard alleen rapporteren;
--verwijder past de opgegeven map aan, dus gebruik dat op een kopie of branch.
"""
import argparse, ast, collections, pathlib, re, sys
p = argparse.ArgumentParser(); p.add_argument('map'); p.add_argument('--verwijder', action='store_true'); a = p.parse_args()
pkg = pathlib.Path(a.map) / 'custom_components/smart_energy_planner'
HOOK = re.compile(r'^(__\w+__|async_setup\w*|async_unload\w*|async_migrate\w*|async_remove\w*|async_step_\w+|async_added\w*|async_will\w*|async_get_\w+|async_update|async_shutdown|_handle_coordinator_update|_async_update_data|_async_setup|async_supports\w*|system_health_info|async_register|async_press|async_turn_o\w+|async_select_option|async_set_value|get|post)$')
FN = (ast.FunctionDef, ast.AsyncFunctionDef)
def names(nodes):
    out = set()
    for n in nodes:
        for x in ast.walk(n):
            if isinstance(x, ast.Name): out.add(x.id)
            elif isinstance(x, ast.Attribute): out.add(x.attr)
            elif isinstance(x, ast.Constant) and isinstance(x.value, str) and x.value.isidentifier(): out.add(x.value)
            elif isinstance(x, ast.alias): out.add(x.name.split('.')[-1])
    return out
def scan():
    items = {}; live = set()
    for f in sorted(pkg.glob('*.py')):
        def visit(body, prefix):
            for n in body:
                if isinstance(n, FN):
                    deco = any('property' in ast.dump(d) or 'setter' in ast.dump(d) for d in n.decorator_list)
                    items[f.name, prefix + n.name] = (n, bool(HOOK.match(n.name)) or deco)
                elif isinstance(n, ast.ClassDef):
                    live.update(names(n.bases + n.decorator_list)); visit(n.body, prefix + n.name + '.')
                elif not isinstance(n, (ast.Import, ast.ImportFrom)): live.update(names([n]))
        visit(ast.parse(f.read_text()).body, '')
    done = set()
    while True:
        new = [k for k, (n, h) in items.items() if k not in done and (h or n.name in live)]
        if not new: break
        for k in new: done.add(k); live |= names([items[k][0]])
    return {k: n for k, (n, _) in items.items() if k not in done}, len(items)
dead, total = scan(); lines = collections.Counter(); count = collections.Counter()
span = lambda n: (min([n.lineno] + [d.lineno for d in n.decorator_list]), n.end_lineno)
for (f, q), n in dead.items():
    s, e = span(n); lines[f] += e - s + 1; count[f] += 1
    print(f'{f}:{s}-{e} {q} ({e-s+1})')
print(); [print(f'{v:6} regels {count[f]:4} functies  {f}') for f, v in lines.most_common()]
print(f'{sum(lines.values())} regels in {len(dead)} van {total} functies en methoden')
if a.verwijder:
    for f in lines:
        path = pkg / f; src = path.read_text().splitlines(True)
        for s, e in sorted((span(n) for (g, _), n in dead.items() if g == f), reverse=True): del src[s-1:e]
        text = ''.join(src)
        try: ast.parse(text)
        except SyntaxError as x: sys.exit(f'{f}: {x} (lege klasse?)')
        path.write_text(text)
    print('verwijderd')
