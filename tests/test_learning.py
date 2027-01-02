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


def test_describe_summarises_each_kpi():
    data = pd.DataFrame({"dt": pd.date_range("2026-01-01", periods=4), "sales": [1.0, 2.0, 3.0, None],
                         "visits": [10, 10, 10, 10]})

    summary = ForecastKPI(data, date_column="dt").describe().set_index("KPI")

    assert list(summary.index) == ["sales", "visits"]
    assert summary.loc["sales", "Mean"] == 2.0 and summary.loc["sales", "Median"] == 2.0
    assert summary.loc["sales", "Min"] == 1.0 and summary.loc["sales", "Max"] == 3.0
    assert summary.loc["sales", "Missing Values"] == 1
    assert summary.loc["visits", "Std Dev"] == 0


def test_unknown_kpi_is_rejected(forecast):
    with pytest.raises(ValueError, match="KPI 'revenue' not found"):
        forecast.decompose_time_series("revenue", period=7, plot=False)


@pytest.mark.parametrize("period, rows", [(7, 13), (None, 1)])
def test_too_short_series_is_rejected(period, rows):
    data = pd.DataFrame({"dt": pd.date_range("2026-01-01", periods=rows), "kpi": range(1, rows + 1)})

    with pytest.raises(ValueError, match="Not enough data"):
        ForecastKPI(data, date_column="dt").decompose_time_series("kpi", period=period, plot=False)


def test_decomposition_components(forecast):
    result = forecast.decompose_time_series("active_1d", period=7, plot=False)

    seasonal = result.seasonal.to_numpy()
    assert np.allclose(seasonal[:7], seasonal[7:14])  # Weekly pattern
    assert result.trend.dropna().is_monotonic_increasing
