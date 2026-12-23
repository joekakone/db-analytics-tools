import ast
import pathlib
import re

import db_analytics_tools

PACKAGE = pathlib.Path(db_analytics_tools.__file__).parent
# Accented letters and words that only appear in French text
FRENCH = re.compile(r"[àâçéèêëîïôûùœ]|\b(Erreur|Impossible de|Interface de|Bonjour)\b")


def _strings(path):
    tree = ast.parse(path.read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            yield node.lineno, node.value


def test_webapp_text_is_in_english():
    path = PACKAGE / "webapp.py"
    french = [(line, text) for line, text in _strings(path) if FRENCH.search(text)]
    assert french == []


def test_webapp_footer_has_no_fixed_year():
    assert "© 2023" not in (PACKAGE / "webapp.py").read_text(encoding="utf-8")
