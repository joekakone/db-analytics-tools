# coding : utf-8

"""
    DB Analytics Tools : Command Line Interface

    This module provides classes and functions for database interactions and data migration.
"""


#####################################################################################################
import os
import sys
import argparse
import datetime
import getpass
#####################################################################################################


#####################################################################################################
# Date range computation
#####################################################################################################
def compute_dates(freq, start, stop):
    """
    Compute the start and stop dates of the run from offsets relative to now.

    :param freq: Execution frequency: 'D' (days), 'H' (hours), 'W' (weeks) or 'M' (months), case-insensitive.
    :param start: Start offset, e.g. 3 for D-3.
    :param stop: Stop offset, e.g. 1 for D-1.
    :return: A (start_date, stop_date) tuple of formatted strings.
    """
    if freq.upper() == 'D':
        start_date = (datetime.date.today() - datetime.timedelta(days=int(start))).strftime("%Y-%m-%d")
        stop_date = (datetime.date.today()  - datetime.timedelta(days=int(stop))).strftime("%Y-%m-%d")
    elif freq.upper() == 'H':
        start_date = (datetime.datetime.now() - datetime.timedelta(hours=int(start))).strftime("%Y-%m-%d %H:%M:%S")
        stop_date = (datetime.datetime.now()  - datetime.timedelta(hours=int(stop))).strftime("%Y-%m-%d %H:%M:%S")
    elif freq.upper() == 'M':
        start_date = (datetime.date.today() - datetime.timedelta(days=int(start) * 30)).strftime("%Y-%m-%d")
        stop_date = (datetime.date.today()  - datetime.timedelta(days=int(stop) * 30)).strftime("%Y-%m-%d")
    elif freq.upper() == 'W':
        start_date = (datetime.date.today() - datetime.timedelta(weeks=int(start))).strftime("%Y-%m-%d")
        stop_date = (datetime.date.today()  - datetime.timedelta(weeks=int(stop))).strftime("%Y-%m-%d")
    else:
        # raise ValueError("Invalid frequency. Use 'D' for daily, 'M' for monthly, or 'W' for weekly.")
        start_date = (datetime.date.today() - datetime.timedelta(days=1)).strftime("%Y-%m-%d")
        stop_date = (datetime.date.today()  - datetime.timedelta(days=1)).strftime("%Y-%m-%d")

    return start_date, stop_date
#####################################################################################################


#####################################################################################################
# Password
#####################################################################################################
PASSWORD_ENV = "DB_PASSWORD"


def read_password(args, parser):
    """
    Get the database password without exposing it on the command line.

    Order: --password-file, then the DB_PASSWORD environment variable, then an interactive prompt.
    The deprecated --password option is still accepted, with a warning.
    """
    if args.password is not None:
        print(
            "warning: --password is deprecated: the password is visible in the process list and in crontabs. "
            f"Use --password-file or the {PASSWORD_ENV} environment variable instead.",
            file=sys.stderr
        )
        return args.password
    if args.password_file:
        with open(args.password_file, "r", encoding="utf-8") as f:
            return f.read().rstrip("\r\n")
    if os.environ.get(PASSWORD_ENV):
        return os.environ[PASSWORD_ENV]
    if sys.stdin.isatty():
        return getpass.getpass(f"Password for {args.username}@{args.host}: ")
    parser.error(f"no password given: use --password-file or set the {PASSWORD_ENV} environment variable.")
#####################################################################################################


# #####################################################################################################################################
# # DB Analytics CLI  Class
# #####################################################################################################################################
def main():
    """
    Main function for the DB Analytics CLI.
    A command-line interface for managing database analytics tools, including database connections,
    """
    #####################################################################################################
    parser = argparse.ArgumentParser(description="DB Analytics Tools CLI - A command-line interface for managing database analytics tools, including database connections, data migration, and analytics execution.")

    # Database Credentials
    parser.add_argument("--engine", help="Database engine (e.g., greenplum, postgres)", required=True)
    parser.add_argument("--host", help="Host", required=True)
    parser.add_argument("--port", help="Port", required=True)
    parser.add_argument("--database", help="Database", required=True)
    parser.add_argument("--username", help="Username", required=True)
    parser.add_argument("--password-file", help=f"File containing the password (alternatively, set {PASSWORD_ENV})")
    parser.add_argument("--password", help=argparse.SUPPRESS)  # Deprecated: visible in process lists and crontabs

    # Execution Parameters
    parser.add_argument("--start", help="Start date. e.g. 3 for D-3", default=1, required=True)
    parser.add_argument("--stop", help="Stop date. e.g. 1 for D-1", default=1, required=True)
    parser.add_argument("--freq", help="Execution frequency", required=True)
    parser.add_argument("--functions", nargs='+', help="List of functions to run", required=True)

    args = parser.parse_args()
    #####################################################################################################


    #####################################################################################################
    # Compute start and stop dates
    #####################################################################################################
    start_date, stop_date = compute_dates(args.freq, args.start, args.stop)
    #####################################################################################################


    #####################################################################################################
    # Run the pipelines in this process. (The run used to be delegated to a generated Python script:
    # credentials were interpolated into its source code and written to a temporary file.)
    #####################################################################################################
    import db_analytics_tools as db
    import db_analytics_tools.integration as dbi

    client = db.Client(
        host=args.host,
        port=args.port,
        database=args.database,
        username=args.username,
        password=read_password(args, parser),
        engine=args.engine
    )
    etl = dbi.ETL(client)
    etl.run_multiple(functions=args.functions, start_date=start_date, stop_date=stop_date, freq=args.freq)
    #####################################################################################################


if __name__ == "__main__":
    main()
