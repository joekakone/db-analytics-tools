"""
Tests for analytics.pick_sample (stratified sampling).
"""
import pandas as pd
import pytest

from db_analytics_tools.analytics import pick_sample


def make_population(n=200):
    return pd.DataFrame({
        "region": ["north", "south", "east", "west"] * (n // 4),
        "channel": ["web", "shop"] * (n // 2),
        "amount": range(n),
    })


def test_sample_keeps_all_columns():
    population = make_population()

    sample = pick_sample(population, sample_size=0.25)

    assert list(sample.columns) == list(population.columns)


def test_sample_size_and_strata_are_respected():
    population = make_population()

    sample = pick_sample(population, sample_size=0.5)

    # 20 strata (4 regions/channels x 5 amount quintiles) of 10 rows: 5 rows each
    assert len(sample) == 100
    assert set(sample["region"]) == set(population["region"])
    # Every sampled row exists in the population
    assert sample.index.isin(population.index).all()


def test_user_columns_ending_with_bins_are_kept_unchanged():
    population = make_population()
    population["amount_bins"] = ["user-value"] * len(population)

    sample = pick_sample(population, sample_size=0.5, ignore=["amount_bins"])

    assert "amount_bins" in sample.columns
    assert (sample["amount_bins"] == "user-value").all()


def test_rows_with_missing_values_are_not_excluded():
    population = pd.DataFrame({"region": ["north", None] * 50, "amount": range(100)})

    sample = pick_sample(population, sample_size=0.5)

    assert sample["region"].isna().any()
    assert len(sample) == 50


def test_ignoring_every_column_falls_back_to_random_sampling():
    population = make_population()

    sample = pick_sample(population, sample_size=0.1, ignore=list(population.columns))

    assert len(sample) == 20
    assert list(sample.columns) == list(population.columns)


def test_default_ignore_is_not_shared_between_calls():
    import inspect
    assert inspect.signature(pick_sample).parameters["ignore"].default is None


@pytest.mark.parametrize("sample_size", [0, -0.1, 1.5])
def test_invalid_sample_size_is_rejected(sample_size):
    with pytest.raises(ValueError, match="sample_size"):
        pick_sample(make_population(), sample_size=sample_size)


def test_sample_is_reproducible():
    population = make_population()

    assert pick_sample(population, 0.3).equals(pick_sample(population, 0.3))


def test_full_sample_returns_the_whole_population():
    population = make_population()

    sample = pick_sample(population, sample_size=1)

    assert sample.sort_index().equals(population)


def test_population_is_not_modified():
    population = make_population()
    before = population.copy()

    pick_sample(population, sample_size=0.5)

    assert population.equals(before)


def test_fewer_bins_give_fewer_numeric_strata():
    population = pd.DataFrame({"amount": range(100)})

    # 2 bins of 50 rows: 10% of each
    assert len(pick_sample(population, 0.1, bins=2)) == 10


def test_ignored_columns_are_not_used_as_strata():
    # One stratum per distinct id would keep 0 row of each with 10%: ignoring it samples the whole table
    population = pd.DataFrame({"id": [f"id-{i}" for i in range(100)], "amount": range(100)})

    assert len(pick_sample(population, 0.1, ignore=["id"])) == 10


def test_verbose_prints_the_population_and_sample_distributions(capsys):
    population = make_population()

    pick_sample(population, sample_size=0.5, verbose=1)

    out = capsys.readouterr().out
    assert "SAMPLING PROCESS START" in out
    assert "Quantitative Columns (Stratified): ['amount']" in out
    assert "Qualitative Columns (Stratified): ['region', 'channel']" in out
    assert "Feature: region" in out and "Feature: channel" in out
    assert "NUMERICAL VARIABLES COMPARISON" in out
    assert "Population size: 200" in out
    assert "Sample size:     100" in out


def test_quiet_by_default(capsys):
    pick_sample(make_population(), sample_size=0.5)

    assert capsys.readouterr().out == ""


def test_raw_values_are_used_when_quantiles_cannot_be_computed(monkeypatch):
    import db_analytics_tools.analytics as analytics

    def failing_qcut(*args, **kwargs):
        raise ValueError("Bin edges must be unique")

    monkeypatch.setattr(analytics.pd, "qcut", failing_qcut)
    population = pd.DataFrame({"level": [1, 2] * 50})

    sample = pick_sample(population, sample_size=0.5)

    assert sample["level"].value_counts().to_dict() == {1: 25, 2: 25}


@pytest.mark.parametrize("amount", [
    [1.0, None] * 50,               # missing numbers
    [5] * 100,                      # constant column: qcut gives NaN for every row
    pd.array([1, pd.NA] * 50, dtype="Int64"),
])
def test_numeric_columns_with_missing_or_constant_values(amount):
    # It used to fail with KeyError: ('north', nan)
    population = pd.DataFrame({"region": ["north", "south"] * 50, "amount": amount})

    sample = pick_sample(population, sample_size=0.5)

    assert len(sample) == 50
    assert sample["amount"].isna().sum() == pd.Series(amount).isna().sum() // 2
