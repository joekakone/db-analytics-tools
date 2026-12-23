import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import pytest  # noqa: E402

pytest.importorskip("statsmodels")

from db_analytics_tools.learning import ForecastKPI  # noqa: E402


@pytest.fixture
def forecast():
    days = pd.date_range("2026-01-01", periods=28, freq="D")
    values = np.tile([10, 12, 14, 13, 11, 5, 4], 4) + np.arange(28)
    return ForecastKPI(pd.DataFrame({"dt": days, "active_1d": values}), date_column="dt")


@pytest.fixture(autouse=True)
def close_figures():
    yield
    plt.close("all")


def test_decomposition_without_show_does_not_call_plt_show(forecast, monkeypatch):
    calls = []
    monkeypatch.setattr(plt, "show", lambda *a, **k: calls.append(1))

    result = forecast.decompose_time_series("active_1d", period=7, show=False)

    assert calls == []
    assert len(result.trend) == 28
    assert plt.get_fignums()


def test_decomposition_shows_by_default(forecast, monkeypatch):
    calls = []
    monkeypatch.setattr(plt, "show", lambda *a, **k: calls.append(1))

    forecast.decompose_time_series("active_1d", period=7)

    assert calls == [1]


def test_plot_decomposition_returns_an_english_figure(forecast):
    result = forecast.decompose_time_series("active_1d", period=7, plot=False)

    fig = ForecastKPI.plot_decomposition(result, "active_1d")

    assert fig._suptitle.get_text() == "Time series decomposition of active_1d"
    assert [ax.get_title() for ax in fig.axes] == ["Observed", "Trend", "Seasonality", "Residuals (noise)"]


@pytest.mark.parametrize("call", [
    lambda f: f.train_model(),
    lambda f: f.predict(["2026-02-01"]),
])
def test_unimplemented_methods_raise(forecast, call):
    with pytest.raises(NotImplementedError):
        call(forecast)
