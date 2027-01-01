"""
File upload options of the web UI.
"""
import db_analytics_tools.webapp as webapp
from db_analytics_tools import utils


def test_upload_does_not_overwrite_existing_tables_by_default():
    assert list(webapp.DBAnalyticsUI.UPLOAD_IF_EXISTS)[0] == "fail"


def test_upload_options_are_supported_by_dataframe_to_db():
    # "truncate" is handled by utils.truncate_table, the others by DataFrame.to_sql
    assert set(webapp.DBAnalyticsUI.UPLOAD_IF_EXISTS) == {"fail", "append", "replace", "truncate"}
    assert "truncate" in utils.truncate_table.__code__.co_consts
