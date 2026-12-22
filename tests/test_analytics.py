"""
Tests for analytics.pick_sample (stratified sampling).
"""
import pandas as pd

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
