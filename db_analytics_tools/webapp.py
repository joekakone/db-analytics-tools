# coding : utf-8


"""
    DB Analytics Tools : Web User Interface

    This module provides classes and functions for database interactions and data migration.
"""


#####################################################################################################################################
# Package Imports
#####################################################################################################################################
import os
import sys
import io
import html
import hmac
import json
import time
import datetime
import argparse
import subprocess
import threading
import logging
from textwrap import dedent

import streamlit as st
import pandas as pd
import matplotlib.pyplot as plt
from psycopg2 import OperationalError

import db_analytics_tools as db
import db_analytics_tools.integration as dbi
from db_analytics_tools.airflow_api import AirflowRESTAPI
from db_analytics_tools.scheduler import CronManager, validate_db_cli_command
from db_analytics_tools.mail import MailSender
from db_analytics_tools.utils import quote_ident

#####################################################################################################################################
# Logging Configuration
#####################################################################################################################################
LOG_FORMAT = "%(asctime)s [%(levelname)s] %(name)s: %(message)s"
logger = logging.getLogger("DBAnalyticsUI")
#####################################################################################################################################


#####################################################################################################################################
# Authentication Configuration Checks
#####################################################################################################################################
# Set by `db_tools start --insecure-no-auth` for the Streamlit process it launches.
INSECURE_NO_AUTH_ENV = "DB_TOOLS_INSECURE_NO_AUTH"

# Environment variable giving the Streamlit app the path of the configuration file
CONFIG_PATH_ENV = "DB_TOOLS_CONFIG"

# Streamlit script run by `db_tools start`
# (in its own folder: Streamlit puts the script's folder first on sys.path)
STREAMLIT_APP = os.path.join(os.path.dirname(os.path.abspath(__file__)), "app", "streamlit_app.py")

# Keys read from the "auth_config" section of the configuration
AUTH_CONFIG_KEYS = {"auth_enabled", "secret_question", "secret_answer", "allowed_users"}


def secret_answer_matches(answer, expected_answer):
    """
    Compare a login answer with the expected one, case-insensitively and in constant time
    (a plain == leaks, through its duration, how many leading characters are right).
    """
    return hmac.compare_digest(answer.lower().encode("utf-8"), expected_answer.lower().encode("utf-8"))


def load_config(path):
    """
    Read the JSON configuration file of the UI.
    """
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def insecure_no_auth_allowed():
    """
    Return True when the UI was explicitly started without authentication (--insecure-no-auth).
    """
    return os.environ.get(INSECURE_NO_AUTH_ENV) == "1"


def check_auth_config(config, allow_no_auth=False):
    """
    Check that the configuration protects the UI, which gives full access to databases,
    Airflow and scheduled commands.

    :param config: The UI configuration dictionary.
    :param allow_no_auth: True when the UI was explicitly started with --insecure-no-auth.
    :return: A list of error messages; empty when the UI can start.
    """
    auth_config = config.get("auth_config") or {}
    if not isinstance(auth_config, dict):
        return ["auth_config must be a JSON object."]

    # A misspelled key would silently leave authentication disabled
    if "enabled" in auth_config:
        return ['auth_config.enabled is not a supported key: rename it to "auth_enabled".']
    unknown_keys = sorted(set(auth_config) - AUTH_CONFIG_KEYS)
    if unknown_keys:
        logger.warning("Ignoring unknown auth_config keys: %s", ", ".join(unknown_keys))

    auth_enabled = auth_config.get("auth_enabled", False)
    if not isinstance(auth_enabled, bool):
        return [f"auth_config.auth_enabled must be true or false (JSON boolean), got {auth_enabled!r}."]

    if not auth_enabled:
        if allow_no_auth:
            return []
        return [
            "Authentication is disabled: anyone who can reach the UI would get full access to the configured "
            "databases, Airflow instances and scheduled jobs. Enable it in config.json "
            "(auth_config.auth_enabled: true, with a secret_answer and allowed_users), or start the UI with "
            "--insecure-no-auth to run it without authentication on purpose."
        ]

    errors = []
    if not str(auth_config.get("secret_answer") or "").strip():
        errors.append("auth_config.secret_answer is empty: set the answer users must give to log in.")
    allowed_users = auth_config.get("allowed_users")
    if not isinstance(allowed_users, list) or not any(str(user).strip() for user in allowed_users):
        errors.append("auth_config.allowed_users must list at least one user name.")
    return errors
#####################################################################################################################################


#####################################################################################################################################
# DB Analytics UI Class
#####################################################################################################################################
class DBAnalyticsUI:
    """
    A Streamlit-based web application for managing database analytics tools, including database connections,
    """
    app_title = "DB Analytics Tools UI"
    app_favicon = "https://joekakone.github.io/db-analytics-tools/static/img/favicon.svg"
    app_description = """A unified DataOps & ETL Orchestration Platform powered by DB Analytics Tools. 
    Streamline your data engineering workflows with an all-in-one intuitive console designed to manage database environments, 
    automate cron scheduling via db_cli, control Airflow DAGs, and seamlessly bridge your infrastructure to enterprise reporting."""
    #################################################################################################################################
    # Initialization & State Management
    #################################################################################################################################
    def __init__(self, config):
        """
        Initializes the UI with database configuration and pipelines.

        :param config: A dictionary containing configuration details for the database,
                       allowed users, and pipeline configurations.
        """
        self.config = config
        self.app_name = config.get("app_name", "DB Analytics Tools UI")
        self.app_logo = config.get("app_logo", "")
        self.allowed_users = config.get("auth_config", {}).get("allowed_users", [])
        self.auth_enabled = config.get("auth_config", {}).get("auth_enabled", False)
        self.mail_enabled = config.get("email_support", {}).get("email_host", None)
        # The scheduler edits the crontab of the account running the UI: only with an explicit opt-in
        self.cron_enabled = config.get("cron_enabled", False) is True

        #############################################################################################################################
        # Initialize session state variables if they don't exist
        #############################################################################################################################
        initial_state = {
            "auth_status": False,
            "user": None,
            "current_client": None,
            "current_server_name": None,
            "active_module": None,
            "current_airflow": None,
            "current_airflow_name": None,
            "run_custom": False,
            "db_metadatas": {},
            "table_preview_df": None,
            "table_preview_name": None,
            "active_sessions_df": None,
            "airflow_dags_all": None,
            "airflow_dags_active": None,
            "selected_dag_details": None,
            "selected_dag_tasks": None,
            "selected_dag_name": None,
        }
        
        for key, value in initial_state.items():
            if key not in st.session_state:
                st.session_state[key] = value
                
        self.setup_mail_sender()
    #################################################################################################################################
    

    #################################################################################################################################
    # Mail Sender Setup
    #################################################################################################################################
    def setup_mail_sender(self):
        """
        Initializes the MailSender instance based on the configuration.
        """
        if self.mail_enabled:
            email_config = self.config.get("email_support", {})
            self.mail_sender = MailSender(
                email_host=email_config.get("email_host"),
                email_port=email_config.get("email_port"),
                email_user=email_config.get("email_user"),
                email_password=email_config.get("email_password"),
                email_use_tls=email_config.get("email_use_tls", False),
                email_use_ssl=email_config.get("email_use_ssl", False),
                email_from=email_config.get("email_from", None),
                email_timeout=email_config.get("email_timeout", 30)
            )
            self.email_destinator = email_config.get("email_destinator", [])
        else:
            self.mail_sender = None
            
    def send_mail_notification(self, subject, message, to_addresses):
        """
        Sends an email notification using the configured MailSender.

        :param subject: The subject of the email.
        :param message: The body content of the email.
        :param to_addresses: A list of recipient email addresses.
        """
        if not self.mail_enabled or not self.mail_sender or not self.email_destinator:
            logger.warning("Email support is not configured. Cannot send email notification.")
            return
        
        try:
            with self.mail_sender as sender:
                sender.send_mail(receiver_address=to_addresses, subject=subject, body_html=message)
            logger.info("Email notification successfully sent to %s | Subject: %s", to_addresses, subject)
        except Exception as e:
            logger.error("Failed to send email notification to %s: %s", to_addresses, e, exc_info=True)
    #################################################################################################################################


    #################################################################################################################################
    # Main Application Logic
    #################################################################################################################################
    def run(self):
        """
        Launch the Streamlit application.
        """
        # Configure logging here, in the app process, rather than when the module is imported
        logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
        st.set_page_config(page_title=self.app_title, page_icon=self.app_favicon, layout="wide")

        #############################################################################################################################
        # 1. Authentication
        #############################################################################################################################
        # Fail closed: never serve the UI with an unsafe authentication configuration,
        # even when this script is started directly with `streamlit run`.
        config_errors = check_auth_config(self.config, allow_no_auth=insecure_no_auth_allowed())
        if config_errors:
            for error in config_errors:
                logger.error("Refusing to serve the UI: %s", error)
                st.error(error, width='stretch')
            return

        if (not self.auth_enabled) or (not self.check_auth()) or (not st.session_state.auth_status):
            if (not self.auth_enabled):
                st.session_state.user = "Guest"
                st.session_state.auth_status = True
                st.warning("Authentication is disabled (--insecure-no-auth): anyone who can reach this page has full access.", width='stretch')
            else:
                return

        #############################################################################################################################
        # 2. Sidebar Management
        #############################################################################################################################
        self.sidebar_management()

        #############################################################################################################################
        # 3. Route
        #############################################################################################################################
        module = st.session_state.active_module

        if module == "DB":
            self._render_db_module()
        elif module == "Airflow":
            self._render_airflow_module()
        else:
            self._render_default_view()
    #################################################################################################################################


    #################################################################################################################################
    # Authentication
    #################################################################################################################################
    def check_auth(self):
        """
        Show the login screen: users sign in by answering the secret question.
        """
        if not st.session_state.auth_status:
            col1, col2, col3 = st.columns([1, 2, 1])
            with col2:
                st.markdown(f'<div style="text-align: center;"><img src="{html.escape(self.app_logo, quote=True)}" width="150"></div>', unsafe_allow_html=True)
                st.markdown('<h1 style="text-align: center;">Authentication 🔒</h1>', unsafe_allow_html=True)
                
                # Credentials Form
                user = st.text_input("Username")
                question = self.config.get("auth_config", {}).get("secret_question", "Secret Question")
                answer = st.text_input(f"Secret Question : {question}", type="password")
                accept = st.checkbox("I accept the terms and conditions", value=False)
                
                # Authentication Logic
                if st.button("Login", type="secondary", width='stretch'):
                    expected_answer = self.config.get("auth_config", {}).get("secret_answer", "")
                    if user == "" or answer == "":
                        logger.warning("Login attempt with missing credentials.")
                        st.error("Missing credentials!", width='stretch')
                    elif user not in self.allowed_users:
                        logger.warning("Unauthorized login attempt for user: %s", user)
                        st.error("You are not allowed ! Please contact the administrator.", width='stretch')
                    elif not accept:
                        logger.warning("Login rejected for user %s: terms and conditions not accepted.", user)
                        st.error("You must accept the terms and conditions to get access to the application.", width='stretch')
                    elif secret_answer_matches(answer, expected_answer) and user in self.allowed_users:
                        logger.info("User '%s' authenticated successfully.", user)
                        st.session_state.auth_status = True
                        st.session_state.user = user
                        st.success("Authentication Succeed ! Redirection...", width='stretch')
                        time.sleep(1)
                        st.rerun()
                    else:
                        logger.warning("Failed login attempt for user '%s': invalid credentials.", user)
                        st.error("Something went wrong !", width='stretch')
            return False
        return True
    #################################################################################################################################


    #################################################################################################################################
    # Sidebar Management
    #################################################################################################################################
    def sidebar_management(self):
        """
        Sidebar : Server selection, Connection DB and Airflow.
        """
        with st.sidebar:
            #########################################################################################################################
            # Branding & User Info
            #########################################################################################################################
            st.markdown('<h2 style="text-align: center;">DB Analytics Tools</h2>', unsafe_allow_html=True)
            st.markdown('<p style="text-align: center;">Speed up your analytics workflows</p>', unsafe_allow_html=True)
            if self.app_logo:
                st.markdown(f'<div style="text-align: center;"><img src="{html.escape(self.app_logo, quote=True)}" width="150"></div>', unsafe_allow_html=True)
            st.markdown(f'<p style="text-align: center;">Hello <strong>{html.escape(str(st.session_state.user))}</strong></p>', unsafe_allow_html=True)
            #########################################################################################################################
            
            
            #########################################################################################################################
            # Navigation
            #########################################################################################################################
            is_at_home = st.session_state.active_module is None
            if not is_at_home:
                st.markdown("---")
                if st.button("🏠 Back to Home", type="tertiary", width='stretch'):
                    logger.info("User '%s' navigated back to Home.", st.session_state.get("user", "Unknown"))
                    st.session_state.active_module = None
                    st.rerun()
            st.markdown("---")
            #########################################################################################################################
            
            
            #########################################################################################################################
            # Databases
            #########################################################################################################################
            self._render_db_section()
            
            
            #########################################################################################################################
            # Airflow
            #########################################################################################################################
            self._render_airflow_section()
            
            
            #########################################################################################################################
            # Power BI
            #########################################################################################################################
            self._render_external_links()
            
            
            #########################################################################################################################
            # Logout Button
            #########################################################################################################################
            if st.button("Logout", type="primary", width='stretch'):
                logger.info("User '%s' logged out.", st.session_state.get("user", "Unknown"))
                # Clear the whole session (clients, cached query results, pipelines...), so that nothing
                # from this user stays available; __init__ restores the defaults on the next run.
                for key in list(st.session_state.keys()):
                    del st.session_state[key]
                st.rerun()
            #########################################################################################################################
            
            
            #########################################################################################################################
            # Footer
            #########################################################################################################################
            st.sidebar.markdown("---")
            st.sidebar.markdown(
                "DB Analytics Tools | [About](https://pypi.org/project/db-analytics-tools/)",
                unsafe_allow_html=True
            )
            #########################################################################################################################
    #################################################################################################################################


    #################################################################################################################################
    # Destructive actions
    #################################################################################################################################
    @staticmethod
    def confirmed_button(label, confirmation, key):
        """
        A button for a destructive action: it stays disabled until its confirmation box is ticked.

        :param label: Button label.
        :param confirmation: Checkbox label naming what will be destroyed, e.g. "Drop table sales".
        :param key: Unique widget key; include the target so that changing it clears the confirmation.
        :return: True when the button is clicked.
        """
        confirmed = st.checkbox(confirmation, key=f"{key}__confirm")
        return st.button(label, type="primary", width='stretch', disabled=not confirmed, key=key)

    #################################################################################################################################
    # Table actions: the SQL differs between PostgreSQL/Greenplum and SQL Server
    #################################################################################################################################
    @staticmethod
    def rename_table_sql(engine, table, new_name):
        """
        Statement renaming `table` (schema-qualified, as listed by get_tables) to `new_name`, in the same schema.

        :raises ValueError: If the new name is empty or has a schema.
        """
        new_name = str(new_name).strip()
        if not new_name or "." in new_name:
            raise ValueError("Enter the new table name without schema, e.g. orders_2026.")
        if engine == "mssql":
            # SQL Server has no ALTER TABLE ... RENAME: sp_rename takes the new name without schema
            return "EXEC sp_rename N'{}', N'{}';".format(table.replace("'", "''"), new_name.replace("'", "''"))
        return f"ALTER TABLE {table} RENAME TO {quote_ident(new_name, engine)};"

    @staticmethod
    def move_table_sql(engine, table, schema):
        """
        Statement moving `table` to another schema.
        """
        if engine == "mssql":
            return f"ALTER SCHEMA {quote_ident(schema, engine)} TRANSFER {table};"
        return f"ALTER TABLE {table} SET SCHEMA {quote_ident(schema, engine)};"

    @staticmethod
    def truncate_table_sql(table):
        """
        Statement deleting every row of `table` (SQL Server needs the TABLE keyword).
        """
        return f"TRUNCATE TABLE {table};"
    #################################################################################################################################


    #################################################################################################################################
    # Default Content
    #################################################################################################################################
    def _render_default_view(self):
        """
        Render the default view.
        """
        st.title(self.app_name)
        st.info(self.app_description)
        
        
        #############################################################################################################################
        # Cron Jobs Management
        #############################################################################################################################
        st.markdown("---")
        st.subheader("Scheduled Jobs ⏰")
        CRON_COMMAND_EXAMPLE = (
            "e.g. db_cli --engine postgres --host localhost --port 5432 --database dwh --user etl "
            "--password-file ~/.db_password --start 3 --stop 1 --freq m --functions prod.fn_sales prod.fn_sales_monthly"
        )

        if not self.cron_enabled:
            st.info(
                "The scheduler is disabled. It edits the crontab of the account running this UI: "
                'to use it, set `"cron_enabled": true` in the configuration file.',
                width='stretch'
            )
            return

        cron_manager = CronManager()
        try:
            cron_jobs = cron_manager.read()
        except Exception as e:
            st.error("Maybe your system does not support cron management or an error occurred while fetching cron jobs: " + str(e), width='stretch')
            return

        if cron_jobs.empty:
            st.warning("No scheduled jobs found.", width='stretch')
            # return
        else:
            logger.debug("Fetched %d cron jobs.", len(cron_jobs))
            st.dataframe(cron_jobs, width='stretch', hide_index=True)
        
        tabs = st.tabs([
            "Manage Jobs 🛠️",
            "Schedule a job 📅", 
        ])
        
        with tabs[0]:
            if cron_jobs.empty:
                st.warning("No scheduled jobs found.", width='stretch')
                # return
            else:
                try:
                    click_on_preview_job = False
                    selected_job = st.selectbox("Select a job for action", cron_jobs['id'].unique())
                    selected_job_id = selected_job.replace("DB_TOOLS_ID:", "")
                    selected_job_df = cron_jobs[cron_jobs['id'] == selected_job]
                    is_disabled = selected_job_df.iloc[0]['raw'].startswith("#")
                    
                    c1, c2, c3 = st.columns(3)
                    
                    with c1:
                        with st.form("reschedule_job", clear_on_submit=False, border=False):
                            schedule_interval = st.text_input("Reschedule Job", placeholder="e.g. 0 0 * * *")
                            if st.form_submit_button("📝 Reschedule", width='stretch'):
                                try:
                                    cron_manager.update(comment=selected_job_id, new_schedule=schedule_interval)
                                except ValueError as e:
                                    st.error(str(e))
                                else:
                                    logger.info("Cron job '%s' rescheduled to '%s'", selected_job_id, schedule_interval)
                                    st.success(f"Job rescheduled to {schedule_interval}.")

                    with c2:
                        with st.form("update_command", clear_on_submit=False, border=False):
                            job_command = st.text_input("Update Job Command", placeholder=CRON_COMMAND_EXAMPLE)
                            if st.form_submit_button("📝 Update Command", width='stretch'):
                                try:
                                    cron_manager.update(comment=selected_job_id, new_cmd=validate_db_cli_command(job_command))
                                except ValueError as e:
                                    st.error(str(e))
                                else:
                                    logger.info("Cron job '%s' command updated.", selected_job_id)
                                    st.success("Job command updated.")

                    with c3:
                        st.markdown('<div style="margin-bottom: 0.15rem;"><span style="font-size: 14px; margin-bottom: 0rem;">⚠️ Use with caution !</span></div>', unsafe_allow_html=True)
                        if is_disabled:
                            if st.button("✅ Enable Job", width='stretch'):
                                cron_manager.enable(comment=selected_job_id)
                                logger.info("Cron job '%s' enabled.", selected_job_id)
                                st.success(f"Job {selected_job} enabled.")
                        else:
                            if st.button("🗑️ Disable Job", type="primary", width='stretch'):
                                cron_manager.disable(comment=selected_job_id)
                                logger.info("Cron job '%s' disabled.", selected_job_id)
                                st.success(f"Job {selected_job} disabled.")

                        if self.confirmed_button("🗑️ Delete Job", f"Delete job {selected_job_id}", key=f"delete_job__{selected_job_id}"):
                            cron_manager.delete(comment=selected_job_id)
                            logger.warning("Cron job '%s' deleted.", selected_job_id)
                            st.error(f"Job {selected_job} deleted.")
                    
                    if click_on_preview_job:
                        st.dataframe(selected_job_df, width='stretch', hide_index=True)
                        click_on_preview_job = False

                except Exception as e:
                    logger.error("Error managing cron job: %s", e, exc_info=True)
                    st.error(f"Cannot access the scheduled jobs: {e}")

        
        with tabs[1]:
            with st.form("schedule_job_form", clear_on_submit=True, border=False):
                job_command = st.text_input("Command to Schedule", placeholder=CRON_COMMAND_EXAMPLE)
                job_schedule = st.text_input("Cron Schedule", placeholder="e.g. 0 0 * * *")
                job_comment = st.text_input("Unique Job Comment (ID)", placeholder="e.g. db_sync_weekly")
                submit_job = st.form_submit_button("Schedule Job", type="primary", width='stretch')
                
                if submit_job:
                    if not job_command or not job_schedule or not job_comment:
                        st.error("Please fill in all fields to schedule a job.")
                    else:
                        try:
                            success = cron_manager.create(validate_db_cli_command(job_command), job_schedule, comment=job_comment)
                        except ValueError as e:
                            st.error(str(e))
                            success = None
                        if success:
                            logger.info("Cron job '%s' created with schedule '%s'", job_comment, job_schedule)
                            st.success(f"Job '{job_comment}' scheduled successfully!")
                        elif success is False:
                            logger.warning("Failed to create cron job '%s': comment already exists.", job_comment)
                            st.error(f"A job with the comment '{job_comment}' already exists.")            
    #################################################################################################################################


    #################################################################################################################################
    # Databases
    #################################################################################################################################
    def _get_db_metadatas(self):
        """
        Fetches metadata from the connected database client.

        :return: A dictionary containing metadata such as tables, views, functions, roles, and sessions.
        """
        if not st.session_state.current_client:
            logger.warning("Attempted to fetch DB metadata with no active DB client.")
            st.warning("⚠️ No connected DB client. Please select a server in the sidebar.")
            return None
        
        client = st.session_state.current_client
        server_name = st.session_state.get("current_server_name", "Unknown")
        logger.info("Fetching database metadata for '%s' (engine: %s)...", server_name, getattr(client, "engine", "unknown"))
        t0 = time.time()
        
        tables = client.get_tables(include_all=True, include_size=False)
        views = client.get_views(include_all=True)
        functions = client.get_functions(include_all=True)
        roles = client.get_roles(include_groups=False)
        sessions = client.show_sessions(include_all=True)
        
        elapsed = time.time() - t0
        logger.info("DB metadata loaded for '%s' in %.2fs (%d tables, %d views, %d functions, %d roles, %d sessions).",
                    server_name, elapsed, len(tables), len(views), len(functions), len(roles), len(sessions))
        
        return {
            "tables": tables,
            "views": views,
            "functions": functions,
            "roles": roles,
            "sessions": sessions
        }
    #################################################################################################################################
    
    def _render_db_module(self):
        """
        Render the Database module
        """
        if not st.session_state.current_client:
            st.warning("⚠️ No connected DB client. Please select a server in the sidebar.")
            return
        
        # Get and store DB metadata in session state (cached across widget reruns)
        if not st.session_state.get("db_metadatas"):
            with st.spinner("Fetching database metadata..."):
                st.session_state.db_metadatas = self._get_db_metadatas()
        
        tabs = st.tabs([
            "🏠 DB Summary", 
            "⚡ ETL Execution", 
            "🕵️ Sessions & Locks", 
            "📂 Tables & Storage", 
            "📥 Upload & Download", 
            "🎮 Query Console"
        ])
        
        with tabs[0]: self.db_page_summary()
        with tabs[1]: self.db_page_execution()
        with tabs[2]: self.db_page_sessions()
        with tabs[3]: self.db_page_tables()
        with tabs[4]: self.db_page_migration()
        with tabs[5]: self.db_page_query_console()
    #################################################################################################################################


    #################################################################################################################################
    # Airflow
    #################################################################################################################################
    def _render_airflow_module(self):
        """
        Render the Airflow module.
        """
        if not st.session_state.current_airflow:
            st.warning("⚠️ No configured Airflow Instance.")
            return

        tabs = st.tabs([
            "🏠 DAG Summary", 
            "⚡ DAG Execution"
        
        ])
        with tabs[0]: self.airflow_page_summary()
        with tabs[1]: self.airflow_page_execution()
    #################################################################################################################################







    #################################################################################################################################
    # Databases
    #################################################################################################################################
    def _render_db_section(self):
        """
        Render the Databases section in the sidebar.
        """
        database_list = self.config.get("database_instances", []) + [{"name": "Custom Database"}]
        if not database_list:
            return
        
        is_connected = st.session_state.current_client is not None
        status_emoji = "🟢" if is_connected else "🔴"
        st.subheader(f"🛢️ Databases {status_emoji}")
        
        database_names = [s["name"] for s in database_list]
        selected_database_name = st.selectbox("Choose a DB Server", database_names)
        database_cfg = next(s for s in database_list if s["name"] == selected_database_name)
        
        # DB Authentication Form
        with st.expander("DB Authentication 🔑", expanded=(st.session_state.current_client is None)):
            db_engine = st.text_input("Engine", value=database_cfg.get("engine"), placeholder="e.g. postgres, mssql")
            db_host = st.text_input("Host", value=database_cfg.get("host"))
            db_port = st.text_input("Port", value=database_cfg.get("port"))
            db_database = st.text_input("Database", value=database_cfg.get("database"))
            db_user = st.text_input("Username")
            db_pass = st.text_input("Password", type="password")
            
            if st.button("Connect to DB", type="primary", width='stretch'):
                logger.info("Initiating connection to DB '%s' on %s:%s (engine: %s, user: %s)...",
                            selected_database_name, db_host, db_port, db_engine, db_user)
                try:
                    # Setup client
                    client = db.Client(
                        host=db_host,
                        port=db_port,
                        database=db_database,
                        username=db_user,
                        password=db_pass,
                        engine=db_engine,
                        trust_server_certificate=database_cfg.get("trust_server_certificate", False)
                    )
                    st.session_state.pipelines = self.get_pipelines(database_cfg.get("pipelines", []))
                    
                    st.session_state.current_client = client
                    st.session_state.etl = dbi.ETL(st.session_state.current_client)
                    
                    st.session_state.current_server_name = selected_database_name
                    # Invalidate previous DB metadata and cached previews
                    st.session_state.db_metadatas = {}
                    st.session_state.table_preview_df = None
                    st.session_state.table_preview_name = None
                    st.session_state.active_sessions_df = None
                    
                    logger.info("Successfully connected to DB '%s'", selected_database_name)
                    st.success(f"Connected to {selected_database_name}")
                    
                    # Active Module
                    st.session_state.active_module = "DB"
                    
                    st.rerun()
                except Exception as e:
                    logger.error("Failed to connect to DB '%s': %s", selected_database_name, e, exc_info=True)
                    st.error(f"Failed to connect : {e}")

        st.markdown("---")
    #################################################################################################################################


    #################################################################################################################################
    # Airflow
    #################################################################################################################################
    def _render_airflow_section(self):
        """
        Render the Airflow section in the sidebar.
        """
        airflow_list = self.config.get("airflow_instances", []) + [{"name": "Custom Airflow"}]
        if not airflow_list:
            return
        
        is_connected = st.session_state.current_airflow is not None
        status_emoji = "🟢" if is_connected else "🔴"
        st.subheader(f"🏗️ Airflow {status_emoji}")
        
        airflow_list_names = [a["name"] for a in airflow_list]
        selected_airflow_name = st.selectbox("Choose an Airflow Instance", airflow_list_names)
        airflow_cfg = next(a for a in airflow_list if a["name"] == selected_airflow_name)
        
        # Airflow Authentication Form
        with st.expander("Airflow Authentication 🔑", expanded=(st.session_state.current_client is None)):
            airflow_url = st.text_input("Airflow URL", value=airflow_cfg.get("url"), placeholder="e.g. http://localhost:8080")
            airflow_api_endpoint = st.text_input("API Endpoint", value=airflow_cfg.get("api_endpoint"), placeholder="e.g. api/v2/")
            airflow_user = st.text_input("Airflow Username")
            airflow_pass = st.text_input("Airflow Password", type="password")
            
            if st.button("Connect to Airflow", width='stretch'):
                logger.info("Initiating connection to Airflow instance '%s' at %s...", selected_airflow_name, airflow_url)
                try:
                    # Setup client
                    airflow = AirflowRESTAPI(
                        base_url=airflow_url,
                        api_endpoint=airflow_api_endpoint,
                        username=airflow_user,
                        password=airflow_pass,
                    )
                    st.session_state.current_airflow = airflow
                    st.session_state.current_airflow_name = selected_airflow_name
                    # Invalidate previous Airflow caches
                    st.session_state.airflow_dags_all = None
                    st.session_state.airflow_dags_active = None
                    st.session_state.selected_dag_details = None
                    st.session_state.selected_dag_tasks = None
                    st.session_state.selected_dag_name = None
                    
                    logger.info("Successfully connected to Airflow instance '%s'", selected_airflow_name)
                    st.success(f"Connected to {selected_airflow_name}")
                    
                    # Active Module
                    st.session_state.active_module = "Airflow"
                    
                    st.rerun()
                except Exception as e:
                    logger.error("Failed to connect to Airflow '%s': %s", selected_airflow_name, e, exc_info=True)
                    st.error(f"Failed to connect : {e}")

        st.markdown("---")
    #################################################################################################################################


    #################################################################################################################################
    # Power BI
    #################################################################################################################################
    def _render_external_links(self):
        """
        Renders external links for Power BI instances.
        """
        powerbi_list = self.config.get("powerbi_instances", [])
        
        if powerbi_list:
            st.subheader("📊 Power BI")
            for pb in powerbi_list:
                st.link_button(f"{pb['name']}", pb['url'], width='stretch')
        
        st.markdown("---")
    #################################################################################################################################


    #################################################################################################################################
    # Authentication & Sidebar Management
    #################################################################################################################################
    @staticmethod
    def get_pipelines(input_pipelines):
        """
        Processes and organizes pipeline configurations into a dictionary format
        with pipeline names as keys and pipeline details as values. Additionally,
        it adds single function options for multiple pipelines.

        :param pipelines: A list of pipeline configuration dictionaries.
        :return: A dictionary where each key is a unique pipeline name and each value is the pipeline configuration.
        """
        output_pipelines = {
            f"{elt['pipeline_name']} ({elt['pipeline_type']})": elt
            for elt in input_pipelines
        }
        
        # Add individual functions as single pipelines for multi-function pipelines
        output_pipelines.update({
            f"{fun} ({elt['pipeline_name']})": {
                "pipeline_name": fun,
                "pipeline_type": "single",
                "pipeline_functions": [fun]
            } 
            for elt in input_pipelines if elt["pipeline_type"] == "multiple" for fun in elt["pipeline_functions"]
        })
        
        return output_pipelines
    
    @staticmethod
    def background_etl(client):
        """
        Create an ETL with its own database client, for a pipeline run in a background thread.

        A DB-API connection must not be used by two threads at once: the background run must not share
        the client that the UI keeps using.

        :param client: The client of the UI session.
        :return: An ETL on a new client with the same connection settings.
        """
        return dbi.ETL(db.Client(
            host=client.host,
            port=client.port,
            database=client.database,
            username=client.username,
            password=client.password,
            engine=client.engine,
            keep_connection=client.keep_connection,
            trust_server_certificate=client.trust_server_certificate,
        ))

    def process_function(self, selected_pipeline, start_date, stop_date, freq, reverse=False, pause=0, retries=0, mode="function", session_state=None, mail_notification=False, streamlit=True):
        """
        Executes the selected pipeline with the provided parameters.

        :param selected_pipeline: The name of the pipeline to execute.
        :param start_date: The start date for the pipeline execution.
        :param stop_date: The end date for the pipeline execution.
        :param freq: The frequency of execution (e.g., daily, weekly, monthly).
        :param mode: The mode of execution.
        :param mail_notification: Whether to send email notifications.
        :param session_state: The session state object.
        :return: A result message detailing the selected pipeline and execution parameters.
        """
        
        if session_state["run_custom"]:
            logger.info("Executing custom pipeline target: '%s'", selected_pipeline)
            pipelines = selected_pipeline.split(";")
            if len(pipelines) == 1:
                pipeline_type = "single"
                pipeline_functions = [selected_pipeline]
            else:
                pipeline_type = "multiple"
                pipeline_functions = pipelines
        else:
            pipeline = session_state["pipelines"][selected_pipeline]
            pipeline_type = pipeline["pipeline_type"]
            pipeline_functions = pipeline["pipeline_functions"]
            logger.info("Executing predefined pipeline: '%s' (type: %s)", selected_pipeline, pipeline_type)

        logger.info("Pipeline parameters -> Mode: %s | Start: %s | Stop: %s | Freq: %s | Reverse: %s | Pause: %ss | Retries: %s",
                    mode, start_date, stop_date, freq, reverse, pause, retries)
        t_start = datetime.datetime.now()
        
        try:
            if pipeline_type == "single":
                session_state["etl"].run(
                    function=pipeline_functions[0],
                    mode=mode,
                    start_date=start_date,
                    stop_date=stop_date,
                    freq=freq,
                    reverse=reverse,
                    pause=pause,
                    retries=retries,
                    streamlit=streamlit
                )
            elif pipeline_type == "multiple":
                session_state["etl"].run_multiple(
                    functions=pipeline_functions,
                    mode=mode,
                    start_date=start_date,
                    stop_date=stop_date,
                    freq=freq,
                    reverse=reverse,
                    pause=pause,
                    retries=retries,
                    streamlit=streamlit
                )
            else:
                raise NotImplementedError("Pipeline type not supported.")
        except Exception as e:
            logger.error("Pipeline execution failed for '%s': %s", selected_pipeline, e, exc_info=True)
            raise e

        duration = datetime.datetime.now() - t_start
        result = f"✅ Pipeline: {selected_pipeline} | Total duration: {duration}"
        logger.info("Pipeline completed successfully -> %s", result)
        
        if mail_notification and self.mail_enabled:
            try:
                clean_result = str(result).replace('|', '<br>') if result else "No summary details provided."
                subject = f"DB Analytics Tools - Pipeline Execution Completed: {selected_pipeline}"
                message = dedent(f"""\
                    <html>
                    <body style="font-family: Arial, sans-serif; line-height: 1.6; color: #333333;">
                        <p>Hi,</p>
                        <div style="margin: 15px 0;">
                            {clean_result}
                        </div>
                        <p>Regards,<br>
                        <strong>DB Analytics Tools</strong></p>
                    </body>
                    </html>
                """)
                self.send_mail_notification(
                    subject=subject,
                    message=message,
                    to_addresses=self.email_destinator,
                )
            except Exception as e:
                logger.error("Failed to send execution email notification: %s", e, exc_info=True)
        return result
    
    def render_export_button(self, df: pd.DataFrame, table: str = None):
        """
        Prepares and displays a Streamlit download button to export the DataFrame as a CSV file.
        Optimized to handle memory efficiently and use proper Streamlit layout properties.

        :param df: A pandas DataFrame containing the data to be exported.
        :param table: Optional table name used to generate a descriptive export filename.
        """
        if df is None or df.empty:
            st.warning("No data available to export.")
            return

        # Prepare a clean file prefix and suffix for the export file
        file_prefix = table.replace('.', '__') if table else "query_export"
        file_suffix = datetime.datetime.now().strftime('%Y%m%d_%H%M%S')
        filename_csv = f"{file_prefix}_{file_suffix}.csv"
        
        # Optimize CSV generation in memory to prevent app slowdowns on large DataFrames
        try:
            # We use an in-memory string buffer to avoid duplicating heavy string allocations
            buffer = io.StringIO()
            df.to_csv(buffer, index=False, sep=';', encoding='utf-8')
            csv_data = buffer.getvalue()
            logger.info("Prepared CSV export for table '%s' (%d rows, %d bytes) -> %s", table or "custom", len(df), len(csv_data), filename_csv)
        except Exception as e:
            logger.error("Failed to generate CSV export for table '%s': %s", table, e, exc_info=True)
            st.error(f"Failed to generate CSV export: {e}")
            return
        
        # Streamlit download button
        st.download_button(
            label='Export Table 💾',
            data=csv_data,
            file_name=filename_csv,
            mime="text/csv",
            help="Click to download the displayed data as a semi-colon separated CSV file",
            width='content'
        )
    #################################################################################################################################


    #################################################################################################################################
    # Database Management Pages
    #################################################################################################################################
    @st.fragment
    def db_page_summary(self):
        """
        Database data summary dashboard interface.
        """
        col_title, col_ref = st.columns([3, 1])
        with col_title:
            st.header("DB Summary 🏠")
        with col_ref:
            if st.button("🔄 Refresh Summary", width='stretch'):
                logger.info("User triggered manual refresh of DB Summary.")
                with st.spinner("Refreshing database metadata..."):
                    st.session_state.db_metadatas = self._get_db_metadatas()
                st.toast("Database summary successfully refreshed!", icon="✅")
                st.balloons()
                st.rerun()
                
        st.markdown("---")
        
        # Tables
        tables = st.session_state.db_metadatas["tables"]
        nb_schemas = tables['schemaname'].nunique()
        nb_tables = tables['full_tablename'].nunique()
        nb_partitions = tables['partition_count'].sum()
        nb_users = tables['tableowner'].nunique()
        
        # Sessions
        sessions = st.session_state.db_metadatas["sessions"]
        nb_sessions = sessions['session_id'].nunique()
        
        # Views
        views = st.session_state.db_metadatas["views"]
        nb_views = views['viewname'].nunique()
        
        # Functions
        functions = st.session_state.db_metadatas["functions"]
        nb_functions = functions['functionname'].nunique()
        
        # Roles
        roles = st.session_state.db_metadatas["roles"]
        nb_roles = roles['rolename'].nunique()
        
        # =====================================================================
        # 1. METRICS METADATA BANNER CARDS
        # =====================================================================
        col1, col2, col3, col4 = st.columns(4)
    
        with col1:
            st.metric(label="Total Schemas", value=nb_schemas, border=True)
            st.metric(label="Total Sessions", value=nb_sessions, border=True)
            
        with col2:
            st.metric(label="Total Tables", value=nb_tables, border=True)
            st.metric(label="Total Views", value=nb_views, border=True)
            
        with col3:
            st.metric(label="Total Partitions", value=nb_partitions, border=True)
            st.metric(label="Total Functions", value=nb_functions, border=True)
            
        with col4:
            st.metric(label="Total Users", value=nb_users, border=True)
            st.metric(label="Total Roles", value=nb_roles, border=True)
        
        # =====================================================================
        # 2. ANALYTICS CHARTS (DARK-THEME INTEGRATED)
        # =====================================================================
        st.markdown("---")
        col_ch1, col_ch2, col_ch3 = st.columns(3)
        
        # Chart styling configuration parameters matching Streamlit Dark Theme
        plt.rcParams.update({
            'text.color': '#E0E0E0',
            'axes.labelcolor': '#E0E0E0',
            'xtick.color': '#A0A0A0',
            'ytick.color': '#A0A0A0',
            'axes.edgecolor': '#404040'
        })
        
        with col_ch1:
            counts_schema = tables["schemaname"].value_counts().head(10)
            fig1, ax1 = plt.subplots(figsize=(5, 3.8), facecolor='none')
            ax1.set_facecolor('none')
            bars1 = ax1.barh(counts_schema.index, counts_schema.values, color='#1f77b4')
            ax1.bar_label(bars1, padding=3, color='#E0E0E0')
            ax1.spines['right'].set_visible(False)
            ax1.spines['top'].set_visible(False)
            ax1.set_title("Tables by Schema", color='#FFFFFF', weight='bold')
            st.pyplot(fig1, width='stretch')
            
        with col_ch2:
            counts_owner = tables["tableowner"].value_counts().head(10)
            fig2, ax2 = plt.subplots(figsize=(5, 3.8), facecolor='none')
            ax2.set_facecolor('none')
            bars2 = ax2.barh(counts_owner.index, counts_owner.values, color='#FF7F0E')
            ax2.bar_label(bars2, padding=3, color='#E0E0E0')
            ax2.spines['right'].set_visible(False)
            ax2.spines['top'].set_visible(False)
            ax2.set_title("Tables by Owner", color='#FFFFFF', weight='bold')
            st.pyplot(fig2, width='stretch')
            
        with col_ch3:
            # Fixed: Replaced duplicated schema chart with actionable Session States
            state_col = "state" if "state" in sessions.columns else "status"
            if state_col in sessions.columns:
                counts_sessions = sessions[state_col].fillna("unknown").value_counts()
            else:
                counts_sessions = pd.Series([len(sessions)], index=["active"])
                
            fig3, ax3 = plt.subplots(figsize=(5, 3.8), facecolor='none')
            ax3.set_facecolor('none')
            bars3 = ax3.barh(counts_sessions.index, counts_sessions.values, color='#2CA02C')
            ax3.bar_label(bars3, padding=3, color='#E0E0E0')
            ax3.spines['right'].set_visible(False)
            ax3.spines['top'].set_visible(False)
            ax3.set_title("Sessions by State", color='#FFFFFF', weight='bold')
            st.pyplot(fig3, width='stretch')
        
        # =====================================================================
        # 3. DETAILED INVENTORY DATA DATAFrame & ACTIONS
        # =====================================================================
        st.markdown("---")
        st.dataframe(tables, width='stretch', hide_index=True)
    
    @st.fragment
    def db_page_execution(self):
        """
        Execution interface for custom or predefined functions and procedures.
        """
        st.header("Execution Process ⚡")
        st.markdown("---")
        client = st.session_state.current_client

        # =====================================================================
        # 1. PIPELINE & ENGINE SELECTION
        # =====================================================================
        col_etl, col_mode, col_notify = st.columns(3)
        
        with col_etl:
            options = ["Custom", "Predefined Pipelines", "Database Procedures", "Database Functions"]
            type_etl = st.selectbox(
                "ETL Type", 
                options=options if client.engine != 'mssql' else options[:-1],
                key="execution_type_etl"
            )
            st.session_state.run_custom = (type_etl != "Predefined Pipelines")
            
        with col_mode:
            # Active only for standard database-managed options
            mode = st.radio(
                "Object Type",
                options=["Function", "Procedure"],
                horizontal=True,
                disabled=(type_etl != "Custom" or client.engine == 'mssql'),
                key="execution_object_mode"
            ).lower()
            
        with col_notify:
            # Clean layout for notification toggles without redundant checkbox logic
            mail_notification = st.checkbox(
                "Activate Email Notification", 
                value=False, 
                disabled=self.mail_enabled is None or self.email_destinator == [],
                key="execution_mail_notification"
            )
            # Run in background option only for custom mode
            run_background = st.checkbox(
                "Run in Background", 
                value=False,
                key="execution_run_background"
            )

        st.markdown("---")

        # =====================================================================
        # 2. EXECUTION PARAMETERS FORM
        # =====================================================================
        with st.form("run_pipeline_form", clear_on_submit=False, border=False):
            # Target pipeline/function selection inside the form:
            # Selecting or typing a value here will NEVER trigger a rerun or restart the app!
            if type_etl == "Custom":
                selected_pipeline = st.text_input(
                    "Function/Procedure",
                    placeholder="e.g., reporting.fn_generate_report",
                    help="Use a semicolon (;) to separate multiple entries",
                    key="execution_custom_pipeline"
                )
            elif type_etl == "Database Functions":
                mode = "function"  # Force mode to function for this selection
                functions_df = st.session_state.db_metadatas["functions"]
                functions_df = functions_df[functions_df['type'] == mode]
                functions_list = functions_df['full_functionname'].unique()
                selected_pipeline = st.selectbox(
                    "Function", 
                    list(functions_list),
                    key="execution_db_function"
                )
            elif type_etl == "Database Procedures":
                mode = "procedure"  # Force mode to procedure for this selection
                functions_df = st.session_state.db_metadatas["functions"]
                functions_df = functions_df[functions_df['type'] == mode]
                functions_list = functions_df['full_functionname'].unique()
                selected_pipeline = st.selectbox(
                    "Procedure", 
                    list(functions_list),
                    key="execution_db_procedure"
                )
            else:  # Predefined Pipelines
                selected_pipeline = st.selectbox(
                    "Pipeline", 
                    list(st.session_state.pipelines.keys()),
                    key="execution_predefined_pipeline"
                )
            
            # Force mode to procedure for MSSQL since functions are not supported in this implementation
            if client.engine == 'mssql':
                mode = "procedure"

            col1, col2, col3 = st.columns(3)
            
            with col1:
                start_date = st.date_input("Start Date", key="exec_start_date")
                direction = st.selectbox("Execution Order", ["Normal", "Reverse"], key="exec_direction")
                
            with col2:
                stop_date = st.date_input("Stop Date", key="exec_stop_date")
                pause = st.number_input("Pause (seconds)", min_value=0, value=0, key="exec_pause")
                
            with col3:
                freq_label = st.selectbox("Frequency", list(db.utils.FREQ.keys()), key="exec_freq")
                freq = db.utils.FREQ[freq_label]
                retries = st.number_input("Retries", min_value=0, max_value=3, value=0, key="exec_retries")

            submit_execution = st.form_submit_button("Run Pipeline", type="primary", width='stretch')

        # =====================================================================
        # 3. PROCESSING & EXECUTION HANDLING
        # =====================================================================
        if submit_execution:
            if (not selected_pipeline) or (not selected_pipeline.strip()):
                logger.warning("Pipeline execution aborted: no target function/procedure specified.")
                st.error("Validation Error: Please specify the name of the target function or procedure.")
                return

            st.markdown("---")
            reverse_order = (direction == "Reverse")
            logger.info("Submitting pipeline execution for '%s' (background: %s, reverse: %s, freq: %s)",
                        selected_pipeline.strip(), run_background, reverse_order, freq_label)
            
            # Copy state
            state_copy = dict(st.session_state)
    
            try:
                # Run in background if custom and option selected
                if run_background:
                    state_copy["etl"] = self.background_etl(st.session_state.current_client)
                    threading.Thread(target=self.process_function, daemon=True, kwargs={
                        "selected_pipeline": selected_pipeline.strip(),
                        "start_date": start_date,
                        "stop_date": stop_date,
                        "freq": freq,
                        "reverse": reverse_order,
                        "pause": pause,
                        "retries": retries,
                        "mode": mode,
                        "session_state": state_copy,
                        "mail_notification": mail_notification,
                        "streamlit": False
                    }).start()
                    
                    logger.info("Pipeline '%s' launched in background thread.", selected_pipeline.strip())
                    st.toast(f"Pipeline '{selected_pipeline.strip()}' launched in background!", icon="⚙️")
                    st.info("⚙️ Running in background. A notification will be sent upon completion. Check logs for progress.")
                else:
                    result = self.process_function(
                        selected_pipeline.strip(),
                        start_date=start_date,
                        stop_date=stop_date,
                        freq=freq,
                        reverse=reverse_order,
                        pause=pause,
                        retries=retries,
                        mode=mode,
                        session_state=state_copy,
                        mail_notification=mail_notification
                    )

                    # Successful execution display
                    st.toast("Pipeline completed successfully!", icon="✅")
                    st.success(f"`Execution completed successfully ! | Result: {result}`")
                    st.balloons()
                
            except OperationalError as oe:
                logger.error("OperationalError during pipeline execution for '%s': %s", selected_pipeline, oe, exc_info=True)
                st.error(f"Operational Error encountered during execution: {oe}")
            except Exception as e:
                logger.error("Unexpected error during pipeline execution for '%s': %s", selected_pipeline, e, exc_info=True)
                st.error(f"An unexpected process error occurred: {e}")
                #####################################################################################################################

    @st.fragment
    def db_page_sessions(self):
        """
        Display and manage active database sessions.
        """
        col_title, col_ref = st.columns([3, 1])
        with col_title:
            st.header("Current Sessions 🕵️")
        with col_ref:
            refresh_sessions = st.button("🔄 Refresh Sessions", width='stretch')
            
        client = st.session_state.current_client
        
        try:
            # Fetch active sessions if not already cached or upon manual refresh
            if st.session_state.get("active_sessions_df") is None or refresh_sessions:
                if refresh_sessions:
                    logger.info("User triggered manual refresh of active DB sessions.")
                with st.spinner("Fetching active sessions..."):
                    st.session_state.active_sessions_df = client.show_sessions(include_all=False)
                    if refresh_sessions:
                        st.toast("Sessions list refreshed!", icon="✅")
                    
            sessions = st.session_state.active_sessions_df
            st.dataframe(sessions, width='stretch', hide_index=True)
            
            st.markdown("---")
            col1, col2 = st.columns(2)
            
            with col1:
                st.subheader("Terminate session (PID)")
                
                # Get unique session IDs
                available_pids = sessions["session_id"].unique()
                
                # Use st.form to batch user input actions
                with st.form("kill_pid_form", clear_on_submit=False, border=False):
                    # Fixed: Added 'key' anchor to persist selected value across submission state changes
                    pid_to_kill = st.selectbox(
                        "Choose a PID", 
                        options=available_pids,
                        key="selected_pid_to_terminate"
                    )
                    confirm_kill = st.checkbox("Confirm termination of this session")
                    submit_kill = st.form_submit_button("Terminate PID", type="secondary", width='stretch')

                    if submit_kill and not confirm_kill:
                        st.error("Tick the confirmation box to terminate the session.")
                    elif submit_kill:
                        target_pid = pid_to_kill
                        logger.warning("Terminating active database session PID %s", target_pid)
                        st.toast(f"Terminating PID {target_pid}...", icon="⚠️")
                        st.success(f"Signal successfully sent to PID {target_pid}")
                        
                        # Trigger target termination on the backend
                        client.cancel_query(target_pid)
                        st.session_state.active_sessions_df = None
                        
                        # Wait for the database engine to apply changes before interface update
                        time.sleep(2)
                        
                        # Force rerun to fetch a pristine session list and update the view
                        st.rerun()

            with col2:
                st.subheader("Terminate group of sessions")
                st.markdown('<div style="margin-bottom: 0.15rem;"><span style="font-size: 14px; margin-bottom: 0rem;">⚠️ Use with caution !</span></div>', unsafe_allow_html=True)

                if self.confirmed_button("🔥 Locked Sessions", "Terminate all locked sessions", key="terminate_locked_sessions"):
                    logger.warning("Terminating ALL locked queries on the database.")
                    client.cancel_locked_queries()
                    st.session_state.active_sessions_df = None
                    st.toast("Locked sessions terminated!", icon="🔥")
                    st.warning("Locked Sessions Terminated.", width='stretch')
                    time.sleep(1)
                    st.rerun()

                if self.confirmed_button("🛑 All Sessions", "Terminate all sessions", key="terminate_all_sessions"):
                    logger.warning("CRITICAL: Terminating ALL queries across the database.")
                    client.cancel_all_queries()
                    st.session_state.active_sessions_df = None
                    st.toast("All sessions terminated!", icon="🛑")
                    st.warning("All Sessions Terminated.", width='stretch')
                    time.sleep(1)
                    st.rerun()

        except Exception as e:
            logger.error("Unable to retrieve or manage database sessions: %s", e, exc_info=True)
            st.error(f"Unable to retrieve active database sessions: {e}")

    @st.fragment
    def db_page_tables(self):
        """
        Exploration des tables, tailles et gestion basique.
        """
        col_title, col_ref = st.columns([3, 1])
        with col_title:
            st.header("Tables Management 📂")
        with col_ref:
            refresh_tables = st.button("🔄 Refresh Tables", width='stretch')
            
        client = st.session_state.current_client
        
        try:
            if refresh_tables or not st.session_state.get("db_metadatas"):
                logger.info("Refreshing database tables metadata...")
                with st.spinner("Refreshing tables metadata..."):
                    st.session_state.db_metadatas = self._get_db_metadatas()
                    st.session_state.table_preview_df = None
                    st.session_state.table_preview_name = None
                    if refresh_tables:
                        st.toast("Tables metadata refreshed", icon="🔄")
                    
            tables = st.session_state.db_metadatas["tables"]
            st.dataframe(tables, width='stretch', hide_index=True)
            
            st.markdown("---")
                        
            selected_table = st.selectbox("Select a table for action", tables['full_tablename'].unique())
            
            c1, c2, c3, c4 = st.columns(4)
            with c1:
                with st.form("preview_table", clear_on_submit=False, border=False):
                    nb_rows = st.number_input("Number of rows to preview", min_value=10, max_value=1000, value=100, step=10)
                    if st.form_submit_button("👀 Show Preview", width='stretch'):
                        logger.info("Sampling %d rows from table '%s'", nb_rows, selected_table)
                        st.toast(f"Sampling {nb_rows} rows from {selected_table}...", icon="👀")
                        with st.spinner("Sampling table..."):
                            st.session_state.table_preview_df = client.sample_table(selected_table, nb_rows)
                            st.session_state.table_preview_name = selected_table
            
            with c2:
                with st.form("rename_table", clear_on_submit=False, border=False):
                    new_name = st.text_input("Rename Table", placeholder="Enter new name")
                    if st.form_submit_button("📝 Rename", width='stretch'):
                        logger.warning("Renaming table '%s' to '%s'", selected_table, new_name)
                        client.execute(self.rename_table_sql(client.engine, selected_table, new_name))
                        logger.info("Table '%s' renamed successfully to '%s'", selected_table, new_name)
                        st.session_state.db_metadatas = None
                        st.session_state.table_preview_df = None
                        st.session_state.table_preview_name = None
                        st.toast(f"Table renamed to {new_name}", icon="✅")
                        st.success(f"Table renamed to {new_name}.")
                        time.sleep(1)
                        st.rerun()

            with c3:
                with st.form("change_schema", clear_on_submit=False, border=False):
                    new_schema = st.selectbox("Select the schema", tables['schemaname'].unique())
                    if st.form_submit_button("📝 Change Schema", width='stretch'):
                        logger.warning("Moving table '%s' to schema '%s'", selected_table, new_schema)
                        client.execute(self.move_table_sql(client.engine, selected_table, new_schema))
                        logger.info("Table '%s' moved successfully to schema '%s'", selected_table, new_schema)
                        st.session_state.db_metadatas = None
                        st.session_state.table_preview_df = None
                        st.session_state.table_preview_name = None
                        st.toast(f"Table moved to schema {new_schema}", icon="✅")
                        st.success(f"Table moved to schema {new_schema}.")
                        time.sleep(1)
                        st.rerun()

            with c4:
                st.markdown('<div style="margin-bottom: 0.15rem;"><span style="font-size: 14px; margin-bottom: 0rem;">⚠️ Use with caution !</span></div>', unsafe_allow_html=True)
                if self.confirmed_button("🗑️ Truncate Table", f"Delete all rows of {selected_table}", key=f"truncate_table__{selected_table}"):
                    logger.warning("Truncating table '%s'", selected_table)
                    client.execute(self.truncate_table_sql(selected_table))
                    logger.info("Table '%s' truncated successfully", selected_table)
                    st.session_state.db_metadatas = None
                    st.session_state.table_preview_df = None
                    st.session_state.table_preview_name = None
                    st.toast(f"Table {selected_table} truncated", icon="⚠️")
                    st.warning(f"Table {selected_table} truncated.")
                    time.sleep(1)
                    st.rerun()

                if self.confirmed_button("🗑️ Remove Table", f"Drop table {selected_table}", key=f"drop_table__{selected_table}"):
                    logger.warning("Dropping table '%s'", selected_table)
                    client.execute(f"DROP TABLE {selected_table}")
                    logger.info("Table '%s' dropped successfully", selected_table)
                    st.session_state.db_metadatas = None
                    st.session_state.table_preview_df = None
                    st.session_state.table_preview_name = None
                    st.toast(f"Table {selected_table} deleted", icon="🗑️")
                    st.error(f"Table {selected_table} deleted.")
                    time.sleep(1)
                    st.rerun()
            
            # Persistent table preview (survives subsequent reruns when changing other filters)
            if st.session_state.get("table_preview_df") is not None:
                st.markdown(f"### Preview : `{st.session_state.get('table_preview_name', '')}`")
                st.dataframe(st.session_state.table_preview_df, width='stretch', hide_index=True)

        except Exception as e:
            logger.error("Error accessing or modifying tables: %s", e, exc_info=True)
            st.error(f"Cannot access the tables: {e}")
    
    # File upload: what to do when the destination table exists (first option: the default)
    UPLOAD_IF_EXISTS = {
        "fail": "Stop: do not change an existing table",
        "append": "Append the rows to the table",
        "truncate": "Delete the existing rows first (TRUNCATE)",
        "replace": "Drop and recreate the table",
    }

    @st.fragment
    def db_page_migration(self):
        """
        Displays the data migration page for uploading and managing data files.
        """
        st.header("Data Migration 📥")
        client = st.session_state.current_client
        
        st.markdown("---")
        col1, col2 = st.columns(2)
        
        #############################################################################################################################
        # Upload
        #############################################################################################################################
        with col1:
            file_ok = False
            upload_file_preview = None
            
            st.subheader("Upload data from file")
            file = st.file_uploader("Upload a file", type=["csv", "xlsx"])
            
            # Cache keys
            cached_upload_df_key = "upload_cached_preview_df"
            cached_upload_filename_key = "upload_cached_filename"
            
            if file:
                if cached_upload_filename_key in st.session_state:
                    if st.session_state[cached_upload_filename_key] != file.name:
                        st.session_state.pop(cached_upload_df_key, None)
                        st.session_state.pop(cached_upload_filename_key, None)
            else:
                st.session_state.pop(cached_upload_df_key, None)
                st.session_state.pop(cached_upload_filename_key, None)

            
            #########################################################################################################################
            file_ok = False
            if file and file.name.endswith(".csv"):
                colsep, coldec = st.columns(2)
                with colsep:
                    separator = st.selectbox("Separator", options=[",", ";", "\t", "|"])
                with coldec:
                    decimal = st.selectbox("Decimal Delimiter", options=[".", ","])
                file_ok = True
            elif file and file.name.endswith(".xlsx"):
                sheet_name = st.text_input("Sheet Name")
                file_ok = True
            elif file:
                st.error("Invalid file type. Please upload a valid CSV or Excel file.")
            else:
                st.error("Please upload a valid CSV or Excel file.")
            #########################################################################################################################

            
            #########################################################################################################################
            if file_ok:
                #####################################################################################################################
                if st.button("Preview"):
                    try:
                        logger.info("Generating upload preview for file '%s'...", file.name)
                        if file and file.name.endswith(".csv"):
                            preview_df = pd.read_csv(file, sep=separator, decimal=decimal)
                        else:
                            preview_df = pd.read_excel(file, sheet_name=sheet_name)
                        
                        # Update cache
                        st.session_state[cached_upload_df_key] = preview_df
                        st.session_state[cached_upload_filename_key] = file.name
                        logger.info("Upload preview generated for '%s' (%d rows, %d cols)", file.name, len(preview_df), len(preview_df.columns))
                        st.toast(f"Preview loaded: {len(preview_df)} rows", icon="📄")
                    except Exception as e:
                        logger.error("Failed to generate preview for '%s': %s", file.name, e, exc_info=True)
                        st.error(e, width='stretch')
                #####################################################################################################################
                
                
                #####################################################################################################################
                if cached_upload_df_key in st.session_state:
                    upload_file_preview = st.session_state[cached_upload_df_key]
                    # Show table
                    st.dataframe(upload_file_preview.head(), width='stretch', hide_index=True)
                
                    # Destination table
                    destination_table = st.text_input("Destination Table")
                    if_exists = st.selectbox(
                        "If the table exists", options=list(self.UPLOAD_IF_EXISTS), format_func=self.UPLOAD_IF_EXISTS.get
                    )

                    if st.button("Upload Data"):
                        if not destination_table.strip():
                            st.error("Please enter a valid destination table.")
                        else:
                            try:
                                logger.info("Uploading data to '%s' (%d rows)...", destination_table, len(upload_file_preview))
                                st.toast(f"Uploading data to {destination_table}...", icon="⏳")
                                t_start = time.time()
                                with st.spinner("Loading data into database..."):
                                    db.utils.dataframe_to_db(
                                        dataframe=upload_file_preview,
                                        db_client=client,
                                        destination_table=destination_table,
                                        if_exists=if_exists,
                                        chunksize=50000
                                    )
                                elapsed = time.time() - t_start
                                logger.info("Data successfully loaded into '%s' in %.2fs", destination_table, elapsed)
                                st.success(f"Data insert to {destination_table}", width='stretch')
                                st.toast(f"Inserted into {destination_table} in {elapsed:.1f}s", icon="✅")
                                
                                st.session_state.pop(cached_upload_df_key, None)
                                st.session_state.pop(cached_upload_filename_key, None)
                                st.session_state.db_metadatas = None  # Invalidate DB metadata cache so new table appears in inventory
                            except Exception as e:
                                logger.error("Database insertion failed for '%s': %s", destination_table, e, exc_info=True)
                                st.error(f"Database insertion failed: {e}")

            file_ok = False
            upload_file_preview = None
        #############################################################################################################################
                

        #############################################################################################################################
        # Export
        #############################################################################################################################
        with col2:
            st.subheader("Export data from table")
            
            tables = client.get_tables(include_all=True, include_size=False)
            available_tables = tables['full_tablename'].unique()
            
            selected_table = st.selectbox(
                "Select the table to export", 
                available_tables,
                key="export_target_table_selectbox"
            )
            
            # Session State Cache identifiers
            cached_df_key = "export_cached_preview_df"
            cached_table_key = "export_cached_preview_table_name"
            
            # Flush old cache if user switches target tables to prevent exporting incorrect data
            if cached_table_key in st.session_state:
                if st.session_state[cached_table_key] != selected_table:
                    st.session_state.pop(cached_df_key, None)
                    st.session_state.pop(cached_table_key, None)
            
            # Execute table extraction
            if st.button("Preview table", width='content'):
                try:
                    logger.info("Fetching export preview for table '%s'...", selected_table)
                    sql_query = f"SELECT * FROM {selected_table}"
                    df_preview = client.read_sql(sql_query)
                    
                    # Store the complete pulled dataframe and current active table name inside session state
                    st.session_state[cached_df_key] = df_preview
                    st.session_state[cached_table_key] = selected_table
                    logger.info("Export preview retrieved for '%s' (%d rows)", selected_table, len(df_preview))
                    st.toast(f"Loaded {len(df_preview)} rows for {selected_table}", icon="👀")
                except Exception as e:
                    logger.error("Failed to fetch export preview for '%s': %s", selected_table, e, exc_info=True)
                    st.error(f"Failed to fetch preview: {e}")

            # Safe rendering from cache (Crucial: prevents crash during download triggers!)
            if cached_df_key in st.session_state:
                df_preview_cached = st.session_state[cached_df_key]
                
                st.markdown("### Table Preview (First 10 rows)")
                st.dataframe(df_preview_cached.head(10), width='content', hide_index=True)
                                
                # BUG FIX: Pass the persistent cached DataFrame, not local variables which reset on rerun!
                self.render_export_button(df_preview_cached, selected_table)
        #############################################################################################################################

    @st.fragment
    def db_page_query_console(self):
        """
        Exploration of tables, query execution, and secure in-memory caching.
        """
        st.header("Query Console 🎮")
        client = st.session_state.get("current_client")
        
        if not client:
            st.error("No active database client found. Please connect to a database first.")
            return

        st.markdown("---")
        query = st.text_area(
            label="Drop your query (without ; at the end)",
            value="""SELECT *
FROM public.example_table
LIMIT 100""",
            height=150
        )
        
        # Initialize session state cache keys safely
        if "query_result_df_cached" not in st.session_state:
            st.session_state.query_result_df_cached = None
        if "last_executed_query" not in st.session_state:
            st.session_state.last_executed_query = None

        # Execute query block
        if st.button("Run query", type="primary", width='content'):
            try:
                # Execute query and pull results
                logger.info("Executing custom SQL query (first 200 chars): %s", query.strip()[:200])
                t_start = time.time()
                raw_df = client.read_sql(query)
                elapsed = time.time() - t_start
                
                # Cache the full DataFrame for download, but only preview a subset if needed
                st.session_state.query_result_df_cached = raw_df
                st.session_state.last_executed_query = query
                logger.info("Query executed successfully: %d rows returned in %.2fs", len(raw_df), elapsed)
                st.toast(f"Query returned {len(raw_df)} rows ({elapsed:.2f}s)", icon="✅")
                
            except Exception as e:
                logger.error("Custom query execution failed: %s", e, exc_info=True)
                st.session_state.query_result_df_cached = None
                st.session_state.last_executed_query = None
                st.error(f"Query execution failed: {e}")

        # Persistent rendering block (Runs on every rerun, surviving the button click event state)
        cached_df = st.session_state.query_result_df_cached
        if cached_df is not None:
            # Show a lightweight preview to maintain blazing-fast browser performance
            st.subheader("Data Preview (Showing first 100 rows)")
            st.dataframe(cached_df.head(100), width='content', hide_index=True)
            
            # Pass the cached dataframe so that the export button works flawlessly on subsequent page clicks
            self.render_export_button(cached_df, table="custom_query")
    #################################################################################################################################


    #################################################################################################################################
    # Airflow Management Pages
    #################################################################################################################################
    @st.fragment
    def airflow_page_summary(self):
        """
        Airflow summary page.
        """
        col_title, col_ref = st.columns([3, 1])
        with col_title:
            st.header("Airflow Summary 🏠")
        with col_ref:
            refresh_dags = st.button("🔄 Refresh DAGs", width='stretch')
            
        airflow = st.session_state.current_airflow
            
        st.markdown("---")
        
        try:
            if "airflow_dags_all" not in st.session_state or st.session_state.airflow_dags_all is None or refresh_dags:
                logger.info("Fetching all DAGs from Airflow...")
                with st.spinner("Fetching DAGs from Airflow..."):
                    dags = airflow.get_dags_list(include_all=True)
                    dags["owners"] = dags["owners"].astype(str)
                    dags["is_paused"] = dags["is_paused"].apply(lambda x: {True: "Paused", False: "Active"}.get(x, "Unknown"))
                    dags["folder"] = dags["fileloc"].apply(lambda x: x.split('/')[-2] if '/' in str(x) else str(x))
                    st.session_state.airflow_dags_all = dags
                    logger.info("Successfully fetched %d DAGs from Airflow", len(dags))
                    if refresh_dags:
                        st.toast(f"Retrieved {len(dags)} DAGs from Airflow", icon="🔄")
            dags = st.session_state.airflow_dags_all

            by_owner, by_state, by_folder = st.columns(3)
            with by_owner:
                counts = dags["owners"].value_counts()
                fig1, ax1 = plt.subplots(figsize=(5, 4))
                bars1 = ax1.barh(counts.index, counts.values, color='#1f77b4')

                ax1.bar_label(bars1, padding=3)
                ax1.spines['right'].set_visible(False)
                ax1.spines['top'].set_visible(False)
                plt.title("DAGs by Owners")
                st.pyplot(fig1, width='stretch')
                
            with by_state:
                state_counts = dags["is_paused"].value_counts()
                fig2, ax2 = plt.subplots(figsize=(5, 4))
                ax2.pie(
                    state_counts.values, 
                    labels=state_counts.index, 
                    autopct='%1.1f%%', 
                    startangle=140, 
                    colors=['#ff7f0e', '#2ca02c'],
                    pctdistance=0.85
                )
                # Cercle blanc au milieu pour transformer en Donut (plus lisible)
                centre_circle = plt.Circle((0,0), 0.70, fc='white')
                fig2.gca().add_artist(centre_circle)
                ax2.axis('equal') 
                plt.title("Paused (1) vs Active (0)")
                st.pyplot(fig2, width='stretch')
                
            with by_folder:
                folder_counts = dags["folder"].value_counts().head(10) # Top 10 si trop de dossiers
                fig3, ax3 = plt.subplots(figsize=(5, 4))
                bars3 = ax3.barh(folder_counts.index, folder_counts.values, color='#2ca02c')

                ax3.bar_label(bars3, padding=3)
                ax3.spines['right'].set_visible(False)
                ax3.spines['top'].set_visible(False)
                plt.title("DAGs by Folder")
                st.pyplot(fig3, width='stretch')
            
            st.dataframe(dags, width='stretch', hide_index=True)
        except Exception as e:
            logger.error("Failed to retrieve Airflow DAGs: %s", e, exc_info=True)
            st.error(f"Cannot fetch the DAGs: {e}")
    
    @st.fragment
    def airflow_page_execution(self):
        """
        Page to run DAGs.
        """
        st.header("Execution Process ⚡")
        airflow = st.session_state.current_airflow
            
        st.markdown("---")
        
        try:
            if "airflow_dags_active" not in st.session_state or st.session_state.airflow_dags_active is None:
                logger.info("Fetching active DAGs from Airflow...")
                with st.spinner("Fetching active DAGs..."):
                    dags = airflow.get_dags_list(include_all=False)
                    dags["owners"] = dags["owners"].astype(str)
                    dags["is_paused"] = dags["is_paused"].apply(lambda x: {True: "Paused", False: "Active"}.get(x, "Unknown"))
                    dags["folder"] = dags["fileloc"].apply(lambda x: x.split('/')[-2] if '/' in str(x) else str(x))
                    st.session_state.airflow_dags_active = dags
                    logger.info("Successfully fetched %d active DAGs from Airflow", len(dags))
            dags = st.session_state.airflow_dags_active

            st.dataframe(dags, width='stretch', hide_index=True)

            st.markdown("---")
            
            dag_details, trigger_dag, run_task = st.columns(3)
            
            with dag_details:
                selected_dag = st.selectbox("Choose a DAG to show", dags["dag_id"].unique(), key="dag_details_selectbox")
                if st.button("Show details", type="secondary", width='stretch'):
                    logger.info("Fetching details for Airflow DAG '%s'...", selected_dag)
                    with st.spinner("Fetching DAG details..."):
                        st.session_state.selected_dag_details = airflow.get_dag_details(selected_dag, include_tasks=False)
                        st.session_state.selected_dag_tasks = airflow.get_dag_tasks(dag_id=selected_dag)
                        st.session_state.selected_dag_name = selected_dag
                        logger.info("Details and tasks loaded for Airflow DAG '%s'", selected_dag)
                        st.toast(f"Details loaded for DAG {selected_dag}", icon="ℹ️")
                
                if st.session_state.get("selected_dag_name") == selected_dag and st.session_state.get("selected_dag_details") is not None:
                    st.dataframe(st.session_state.selected_dag_details, width='stretch', hide_index=True)
                    st.dataframe(st.session_state.selected_dag_tasks, width='stretch', hide_index=True)

            with trigger_dag:
                selected_dag_trig = st.selectbox("Choose a DAG to trigger", dags["dag_id"].unique(), key="dag_trigger_selectbox")
                col1, col2 = st.columns(2)
                with col1:
                    start_date = st.date_input("Trigger Start Date", key="trig_start_date").strftime("%Y-%m-%d")
                with col2:
                    stop_date = st.date_input("Trigger Stop Date", key="trig_stop_date").strftime("%Y-%m-%d")
                if st.button("Trigger", type="secondary", width='stretch'):
                    logger.info("Triggering Airflow DAG '%s' (Start: %s, Stop: %s)...", selected_dag_trig, start_date, stop_date)
                    st.toast(f"Triggering DAG {selected_dag_trig}...", icon="⏳")
                    log = airflow.trigger_dag(dag_id=selected_dag_trig, start_date=start_date, end_date=stop_date)
                    st.session_state.airflow_trigger_log = log
                    logger.info("Airflow DAG '%s' triggered. Response: %s", selected_dag_trig, log)
                    st.toast(f"DAG '{selected_dag_trig}' triggered successfully!", icon="🚀")
                
                if st.session_state.get("airflow_trigger_log"):
                    st.json(st.session_state.airflow_trigger_log)

            with run_task:
                selected_dag_bf = st.selectbox("Choose a DAG to backfill", dags["dag_id"].unique(), key="dag_backfill_selectbox")
                col1, col2 = st.columns(2)
                with col1:
                    bf_start_date = st.date_input("Backfill Start Date", key="bf_start_date").strftime("%Y-%m-%d")
                with col2:
                    bf_stop_date = st.date_input("Backfill Stop Date", key="bf_stop_date").strftime("%Y-%m-%d")
                if st.button("Backfill", type="secondary", width='stretch'):
                    logger.info("Triggering backfill for Airflow DAG '%s' (Start: %s, Stop: %s)...", selected_dag_bf, bf_start_date, bf_stop_date)
                    st.toast(f"Triggering backfill for DAG {selected_dag_bf}...", icon="⏳")
                    log = airflow.backfill_dag(dag_id=selected_dag_bf, start_date=bf_start_date, end_date=bf_stop_date, reprocess_behavior="failed")
                    st.session_state.airflow_backfill_log = log
                    logger.info("Airflow DAG '%s' backfill triggered. Response: %s", selected_dag_bf, log)
                    st.toast(f"DAG '{selected_dag_bf}' backfill submitted!", icon="⚡")
                
                if st.session_state.get("airflow_backfill_log"):
                    st.json(st.session_state.airflow_backfill_log)
        except Exception as e:
            logger.error("Error in Airflow execution: %s", e, exc_info=True)
            st.error(f"Error in Airflow execution: {e}")
    #################################################################################################################################
#####################################################################################################################################


#####################################################################################################################################
# Start Streamlit App
#####################################################################################################################################
def main():
    """
    Starts the Streamlit app with the specified configuration file and server settings.
    """
    parser = argparse.ArgumentParser(description="Launch DB Analytics Tools UI")
    parser.add_argument("action", choices=["start"], help="Command to run the application")
    parser.add_argument("--config", required=True, help="Path to the configuration file eg. config.json")
    parser.add_argument(
        "--address", default="127.0.0.1",
        help="Server address to bind Streamlit (default: 127.0.0.1, local access only; use 0.0.0.0 to listen on all interfaces)"
    )
    parser.add_argument("--port", type=int, default=8050, help="Server port to bind Streamlit (default: 8050)")
    parser.add_argument(
        "--insecure-no-auth", action="store_true",
        help="Allow starting the UI with authentication disabled. Anyone who can reach the UI then gets full access."
    )

    args = parser.parse_args()

    # Load the configuration
    config_path = os.path.abspath(args.config)
    config_data = load_config(config_path)

    # Fail fast, before launching Streamlit, if the UI would be served without protection
    config_errors = check_auth_config(config_data, allow_no_auth=args.insecure_no_auth)
    if config_errors:
        parser.exit(2, "".join(f"error: {error}\n" for error in config_errors))
    if args.insecure_no_auth:
        logger.warning("Starting the UI with --insecure-no-auth: anyone who can reach it gets full access.")

    # The app reads the configuration file itself: its secrets are never copied to a temporary file
    env = dict(os.environ)
    env[CONFIG_PATH_ENV] = config_path

    # The app re-checks the authentication configuration: tell it whether --insecure-no-auth was given
    if args.insecure_no_auth:
        env[INSECURE_NO_AUTH_ENV] = "1"
    else:
        env.pop(INSECURE_NO_AUTH_ENV, None)

    # Run the Streamlit app shipped with the package
    # With the current interpreter: the `streamlit` script may not be on PATH (e.g. an unactivated virtualenv)
    subprocess.run([
        sys.executable, "-m", "streamlit", "run", STREAMLIT_APP,
        "--server.address", args.address,
        "--server.port", str(args.port),
        "--server.headless", "true"
    ], env=env)
#####################################################################################################################################


if __name__ == "__main__":
    try:
        main()
    except SystemExit:
        pass
