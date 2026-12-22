# coding : utf-8

from setuptools import setup, find_packages

with open("README.md", "r") as f:
    long_description = f.read()

setup(
    name="db_analytics_tools",
    version="0.2.4",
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
        "psycopg2-binary>=2.9.9",
        "pyodbc>=5.1.0",
        "pandas>=2.2.1",
        "SQLAlchemy>=2.0.29",
        "streamlit>=1.32.2",
        "matplotlib>=3.4.3",
        "statsmodels>=0.13.5",
        "requests>=2.32.3",
        "openpyxl>=3.1.5",
        "python-crontab>=3.1.0",
        "apache-airflow>=3.1.0",
    ],
    python_requires=">=3.9",
    packages=find_packages(),
    entry_points={
        "console_scripts": [
            "db_tools=db_analytics_tools.webapp:main",
            "db_tools_v1=db_analytics_tools.webapp_v1:main",
            "db_cli=db_analytics_tools.cli:main",
        ],
    },
)