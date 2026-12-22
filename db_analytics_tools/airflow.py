# coding: utf-8

"""
    Deprecated alias of db_analytics_tools.airflow_api, kept for one release.

    Import from db_analytics_tools.airflow_api instead.
"""

import warnings

from db_analytics_tools.airflow_api import *  # noqa: F401,F403
from db_analytics_tools.airflow_api import (  # noqa: F401
    AirflowRESTAPI,
    AirflowRESTAPIV1,
    bulk_insert_dataframe,
    bulk_insert_dataframe_db_to_db,
    create_client_from_airflow,
    extract_table_to_csv,
    fetch_data,
)

warnings.warn(
    "db_analytics_tools.airflow is deprecated and will be removed in the next release: "
    "import from db_analytics_tools.airflow_api instead.",
    DeprecationWarning,
    stacklevel=2,
)
