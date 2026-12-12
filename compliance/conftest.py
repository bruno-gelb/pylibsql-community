"""SQLAlchemy's dialect compliance suite, run on pylibsql's dialects against libsql-server.

SQLAlchemy's pytest plugin takes over the session, so this is a pytest run of its own: `cd compliance && uv run
pytest`. test.cfg names the server (`--dburi` changes it) and the requirements class.
"""

import pytest

# before anything imports sqlalchemy.testing
pytest.register_assert_rewrite("sqlalchemy.testing.assertions")

from sqlalchemy.dialects import registry
from sqlalchemy.dialects.sqlite import provision as sqlite_provision

# the entry points do this once the package is installed; here it also wins over sqlalchemy-libsql, if present
registry.register("sqlite.libsql", "pylibsql.sqlalchemy", "SQLiteDialect_libsql")
registry.register("sqlite.aiolibsql", "pylibsql.sqlalchemy", "SQLiteDialect_aiolibsql")

# the SQLite provisioning ATTACHes a file as test_schema on every connection; the server refuses ATTACH, and the
# requirements leave schemas out
sqlite_provision.post_configure_engine.fns["sqlite"] = lambda url, engine, follower_ident: None

from sqlalchemy.testing.plugin.pytestplugin import *
