# coding : utf-8

import re
from pathlib import Path

from setuptools import setup, find_packages

HERE = Path(__file__).parent


def read_version():
    """
    Read __version__ from the package without importing it
    (importing would require pandas, SQLAlchemy, ... at build time).
    db_analytics_tools/__init__.py is the single source of truth for the version.
    """
    init_file = (HERE / "db_analytics_tools" / "__init__.py").read_text(encoding="utf-8")
    match = re.search(r'^__version__\s*=\s*["\']([^"\']+)["\']', init_file, re.M)
    if not match:
        raise RuntimeError("Unable to find __version__ in db_analytics_tools/__init__.py")
    return match.group(1)


long_description = (HERE / "README.md").read_text(encoding="utf-8")

setup(
    name="db_analytics_tools",
    version=read_version(),
    url="https://joekakone.github.io/db-analytics-tools",
    download_url="https://github.com/joekakone/db-analytics-tools",
    project_urls={
        "Bug Tracker": "https://github.com/joekakone/db-analytics-tools/issues",
        "Documentation": "https://joekakone.github.io/db-analytics-tools/docs",
        "Source Code": "https://github.com/joekakone/db-analytics-tools",
    },
    license="MIT",
    classifiers=[
        "License :: OSI Approved :: MIT License",
        "Programming Language :: Python :: 3",
        "Operating System :: OS Independent",
    ],
    author="Joseph Konka",
    author_email="konka.datanalytics@gmail.com",
    description="Databases Tools for Data Analytics",
    keywords="databases analytics etl sql orc",
    long_description=long_description,
    long_description_content_type="text/markdown",
    install_requires=[
        "psycopg2-binary>=2.9.9,<3",
        "pyodbc>=5.1.0,<6",
        "pandas>=2.2.1,<4",
        "SQLAlchemy>=2.0.29,<3",
        "streamlit>=1.49.0,<2",
        "matplotlib>=3.4.3,<4",
        "statsmodels>=0.13.5,<1",
        "requests>=2.32.3,<3",
        "openpyxl>=3.1.5,<4",
        "apache-airflow>=3.1.0,<4",
    ],
    python_requires=">=3.10",
    packages=find_packages(),
    entry_points={
        "console_scripts": [
            "db_tools=db_analytics_tools.webapp:main",
            "db_tools_v1=db_analytics_tools.webapp_v1:main",
            "db_cli=db_analytics_tools.cli:main",
        ],
    },
)