"""
Tests for utils.get_config.
"""
import json

from db_analytics_tools.utils import get_config


def test_config_file_is_read_as_utf8(tmp_path):
    # config.json is UTF-8 (the web UI reads it so). Read with the locale encoding, names with accents
    # came out wrong on Windows (cp1252), and some UTF-8 files could not be read at all.
    path = tmp_path / "config.json"
    path.write_bytes(json.dumps({"name": "Entrepôt Lomé – 2026"}, ensure_ascii=False).encode("utf-8"))

    assert get_config(str(path)) == {"name": "Entrepôt Lomé – 2026"}
