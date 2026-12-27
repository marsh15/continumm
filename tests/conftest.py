"""Give each pytest-xdist worker its own PostgreSQL cluster.

``scripts/test_db.py`` starts one throwaway cluster per worker and lists their
ports. Database fixtures reset schemas and cluster-wide roles, so workers must
not share a server. Without those ports, this file does nothing.
"""

from __future__ import annotations

import os

_ports = os.environ.get("CONTINUUM_TEST_PG_PORTS", "").split(",")
_worker = os.environ.get("PYTEST_XDIST_WORKER")
if _worker and _ports[0]:
    _own = _ports[int(_worker.removeprefix("gw"))]
    for _name, _value in list(os.environ.items()):
        if _name.startswith("CONTINUUM_") and _name.endswith("TEST_DATABASE_URL"):
            os.environ[_name] = _value.replace(f":{_ports[0]}/", f":{_own}/")
