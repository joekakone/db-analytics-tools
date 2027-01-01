# coding : utf-8

"""
    Streamlit entry point of the DB Analytics Tools UI, started by `db_tools start`.

    The configuration is read from the file named by the DB_TOOLS_CONFIG environment variable,
    so it is never copied to a temporary file.
"""

import os

from db_analytics_tools.webapp import CONFIG_PATH_ENV, DBAnalyticsUI, load_config


DBAnalyticsUI(load_config(os.environ[CONFIG_PATH_ENV])).run()
