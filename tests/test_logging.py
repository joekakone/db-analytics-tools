"""
Importing the library must not change the application's logging configuration.
"""
import importlib
import logging

import pytest


@pytest.mark.parametrize("module_name", ["db_analytics_tools.scheduler"])
def test_import_keeps_root_logger_configuration(module_name):
    root = logging.getLogger()
    sentinel = logging.NullHandler()
    old_handlers, old_level = root.handlers[:], root.level
    root.handlers = [sentinel]
    root.setLevel(logging.DEBUG)
    try:
        importlib.reload(importlib.import_module(module_name))

        assert root.handlers == [sentinel]
        assert root.level == logging.DEBUG
    finally:
        root.handlers, root.level = old_handlers, old_level
