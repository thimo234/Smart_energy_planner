#!/bin/bash
# Laadt alle modules in een wegwerpcontainer met de echte Home Assistant-versie,
# zonder netwerk en zonder toegang tot de echte configuratie.
R=$(cd "${1:-.}" && pwd)
docker run --rm -i --network none -v "$R:/project:ro" -e PYTHONDONTWRITEBYTECODE=1 --entrypoint python3 \
  "${HA_IMAGE:-ghcr.io/home-assistant/home-assistant:stable}" - <<'P'
import sys, dis, types, builtins, importlib, pathlib
sys.path.insert(0, '/project')
pkg = 'custom_components.smart_energy_planner'; bad = n = 0
for f in sorted(pathlib.Path('/project/custom_components/smart_energy_planner').glob('*.py')):
    name = pkg if f.stem == '__init__' else f'{pkg}.{f.stem}'
    try: m = importlib.import_module(name)
    except Exception as e: print('LAADT NIET', name, repr(e)); bad += 1; continue
    n += 1; todo = [compile(f.read_text(), str(f), 'exec')]
    while todo:
        c = todo.pop(); todo += [k for k in c.co_consts if isinstance(k, types.CodeType)]
        ins = list(dis.get_instructions(c))
        for i, x in enumerate(ins):
            if x.opname == 'LOAD_GLOBAL' and not hasattr(m, x.argval) and not hasattr(builtins, x.argval):
                print('ONBEKENDE NAAM', f.name, c.co_name, x.argval); bad += 1
            if x.opname == 'IMPORT_NAME' and x.argval and isinstance(ins[i-1].argval, tuple):
                try:
                    src = importlib.import_module(('.' + x.argval) if ins[i-2].argval == 1 else x.argval, pkg if ins[i-2].argval == 1 else None)
                    for w in ins[i-1].argval:
                        if w != '*' and not hasattr(src, w):
                            try: importlib.import_module(src.__name__ + '.' + w)
                            except ImportError: print('IMPORT MIST', f.name, c.co_name, x.argval, w); bad += 1
                except ImportError as e: print('IMPORT MIST', f.name, c.co_name, x.argval, e); bad += 1
from homeassistant.const import __version__
print(f'{n} modules geladen in Home Assistant {__version__}, {bad} problemen'); sys.exit(bool(bad))
P
