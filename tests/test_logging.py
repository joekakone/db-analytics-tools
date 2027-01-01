"""
Importing the library must not change the application's logging configuration.
"""
import importlib
import logging
import sys
import types

import pytest


@pytest.fixture
def fake_airflow_client():
    # apache-airflow configures the root logger when it is imported: keep it out of this test
    name = "db_analytics_tools.airflow"
    real = sys.modules.get(name)
    fake = types.ModuleType(name)
    fake.AirflowRESTAPI = object
    sys.modules[name] = fake
    yield
    if real is None:
        del sys.modules[name]
    else:
        sys.modules[name] = real
    # Do not leave the web UI bound to the fake client for the next tests
    if "db_analytics_tools.webapp" in sys.modules:
        importlib.reload(sys.modules["db_analytics_tools.webapp"])


@pytest.mark.parametrize("module_name", ["db_analytics_tools.scheduler", "db_analytics_tools.webapp"])
def test_import_keeps_root_logger_configuration(module_name, fake_airflow_client):
    # Start from an unconfigured root logger (pytest adds its own handlers during the test)
    root = logging.getLogger()
    old_handlers, old_level = root.handlers[:], root.level
    root.handlers = []
    root.setLevel(logging.DEBUG)
    try:
        importlib.reload(importlib.import_module(module_name))

        handlers, level = root.handlers[:], root.level
    finally:
        root.handlers, root.level = old_handlers, old_level

    assert handlers == []
    assert level == logging.DEBUG
