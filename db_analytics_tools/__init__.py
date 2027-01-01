"""
    DB Analytics Tools
    Databases Analytics Tools is a Python open source micro framework for data analytics.
    DB Analytics Tools is built on top of Psycopg2, Pyodbc, Pandas, Matplotlib and Scikit-learn.
    It helps data analysts to interact with data warehouses as traditional databases clients.
"""

from .utils import Client

# Single source of truth for the package version: bump it here only.
__version__ = "0.2.5rc1"

__all__ = ["Client", "__version__"]
