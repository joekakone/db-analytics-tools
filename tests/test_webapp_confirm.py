"""
Destructive actions of the web UI need an explicit confirmation.
"""
from streamlit.testing.v1 import AppTest

SCRIPT = """
import streamlit as st
from db_analytics_tools.webapp import DBAnalyticsUI

if DBAnalyticsUI.confirmed_button("Remove Table", "Drop table sales", key="drop_table__sales"):
    st.write("dropped")
"""


def dropped(app):
    return any(md.value == "dropped" for md in app.markdown)


def test_button_is_disabled_until_confirmed():
    app = AppTest.from_string(SCRIPT, default_timeout=30).run()

    assert app.checkbox[0].label == "Drop table sales"
    assert app.button[0].disabled


def test_click_after_confirmation_runs_the_action():
    app = AppTest.from_string(SCRIPT, default_timeout=30).run()

    app.checkbox[0].check().run()
    assert not app.button[0].disabled
    app.button[0].click().run()

    assert dropped(app)
