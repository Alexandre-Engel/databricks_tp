# tests/test_gold.py

import pytest
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, DateType
from pyspark.sql import Row
from datetime import date

from sales_pipeline.gold.aggregation import convert_to_eur, create_aggregation


def make_silver_df_for_currency(spark):
    schema = StructType([
        StructField("Nom_Produit", StringType(), True),
        StructField("Montant_Total", DoubleType(), True),
        StructField("Devise", StringType(), True)
    ])
    data = [
        ("A", 100.0, "USD"),
        ("B", 50.0, "EUR"),
        ("C", 1000.0, "JPY")
    ]
    return spark.createDataFrame(data, schema)


def make_silver_df_for_agg(spark):
    schema = StructType([
        StructField("Nom_Produit", StringType(), True),
        StructField("Quantité", IntegerType(), True),
        StructField("Nom_Boutique", StringType(), True)
    ])
    data = [
        ("Prod A", 2, "boutique_paris"),
        ("Prod A", 3, "boutique_paris"),
        ("Prod B", 1, "boutique_tokyo"),
    ]
    return spark.createDataFrame(data, schema)


def test_convert_to_eur(spark, config):
    cfg = config.copy()
    # Ensure we have specific conversion rates for test
    cfg["gold"]["currency_rates"] = {"USD": 0.9, "EUR": 1.0, "JPY": 0.007}
    df = make_silver_df_for_currency(spark)

    df_conv = convert_to_eur(df, cfg)

    # all Devise must be 'EUR'
    devs = set(r.Devise for r in df_conv.select("Devise").collect())
    assert devs == {"EUR"}

    # check conversion on known row (USD 100 -> 90.0 after rate 0.9)
    rows = {r.Nom_Produit: r.Montant_Total for r in df_conv.select("Nom_Produit", "Montant_Total").collect()}
    assert pytest.approx(rows["A"], rel=1e-3) == 100.0 * 0.9
    assert pytest.approx(rows["B"], rel=1e-3) == 50.0 * 1.0
    assert pytest.approx(rows["C"], rel=1e-3) == 1000.0 * 0.007


def test_create_aggregation_simple_sum(spark):
    df = make_silver_df_for_agg(spark)

    agg_config = {
        "name": "top_produits_quantite",
        "group_by": ["Nom_Produit"],
        "metrics": [{"type": "sum", "column": "Quantité", "alias": "Quantite_Totale"}],
        "order_by": [{"column": "Quantite_Totale", "direction": "desc"}],
        "limit": 10
    }

    df_agg = create_aggregation(df, agg_config)
    # columns presence
    assert "Nom_Produit" in df_agg.columns or "Nom_Produit" in [c.name for c in df_agg.schema]
    assert "Quantite_Totale" in df_agg.columns

    # Check sum correctness for Prod A (2 + 3 = 5)
    rows = {r.Nom_Produit: r.Quantite_Totale for r in df_agg.select("Nom_Produit", "Quantite_Totale").collect()}
    assert rows.get("Prod A", 0) == 5
