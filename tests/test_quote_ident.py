"""
Identifiers written into SQL statements.
"""
import pytest

from db_analytics_tools.utils import quote_ident


@pytest.mark.parametrize("name, engine, expected", [
    ("sales", "postgres", "sales"),
    ("public.Sales", "postgres", "public.Sales"),          # plain names keep PostgreSQL's case folding
    ("dbo.sales_2026", "mssql", "dbo.sales_2026"),
    ("public.my table", "postgres", 'public."my table"'),
    ("dbo.my table", "mssql", "dbo.[my table]"),
    ('public."My Table"', "postgres", 'public."My Table"'),  # already quoted
    ("dbo.[My Table]", "mssql", "dbo.[My Table]"),
    ("dwh.dbo.sales", "mssql", "dwh.dbo.sales"),
    ("élèves", "postgres", '"élèves"'),
])
def test_quote_ident(name, engine, expected):
    assert quote_ident(name, engine) == expected


@pytest.mark.parametrize("name, engine, expected", [
    ("sales; drop table users --", "postgres", '"sales; drop table users --"'),
    ('x" ; drop table users; --', "postgres", '"x"" ; drop table users; --"'),
    ("x] ; drop table users; --", "mssql", "[x]] ; drop table users; --]"),
])
def test_quote_ident_neutralizes_injection(name, engine, expected):
    assert quote_ident(name, engine) == expected


@pytest.mark.parametrize("name", ["", "a..b", ".a", "a.b.c.d"])
def test_quote_ident_rejects_invalid_names(name):
    with pytest.raises(ValueError):
        quote_ident(name)
