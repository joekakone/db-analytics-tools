import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
import pytest  # noqa: E402

from db_analytics_tools import plotting  # noqa: E402

DATA = pd.DataFrame({"name": ["a", "b", "c"], "value": [1, 2, 3]})


@pytest.fixture(autouse=True)
def close_figures():
    yield
    plt.close("all")


@pytest.mark.parametrize("draw, args", [
    (plotting.pie_chart, ("name", "value")),
    (plotting.donut_chart, ("name", "value")),
    (plotting.bar_plot, ("name", "value")),
    (plotting.line_plot, ("name", "value")),
])
def test_plots_draw_on_the_given_axes(draw, args):
    fig, ax = plt.subplots()

    assert draw(*args, DATA, ax=ax) is ax
    assert ax.patches or ax.lines


def test_plots_default_to_the_current_axes():
    fig, ax = plt.subplots()

    assert plotting.bar_plot("name", "value", DATA) is ax


def test_donut_chart_has_a_hole():
    _, pie_ax = plt.subplots()
    _, donut_ax = plt.subplots()

    plotting.pie_chart("name", "value", DATA, ax=pie_ax)
    plotting.donut_chart("name", "value", DATA, ax=donut_ax, width=0.3)

    assert all(wedge.width is None for wedge in pie_ax.patches)
    assert all(wedge.width == pytest.approx(0.3) for wedge in donut_ax.patches)
