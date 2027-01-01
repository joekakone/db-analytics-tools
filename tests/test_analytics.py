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
