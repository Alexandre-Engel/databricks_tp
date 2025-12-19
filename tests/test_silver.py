# tests/test_silver.py

import pytest
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)
from pyspark.sql import Row
from datetime import date

from sales_pipeline.silver.cleaning import (
    harmonize_columns,
    cast_columns_from_schema,
    parse_dates,
    translate_products,
    add_boutique_metadata,
    select_final_columns,
    validate_data
)


def make_bronze_df(spark):
    """
    DataFrame d'exemple en schema 'us_like' (Product_Name, Sale_Date, Quantity, Total_Amount)
    """
    schema = StructType([
        StructField("Product_Name", StringType(), True),
        StructField("Sale_Date", StringType(), True),
        StructField("Quantity", IntegerType(), True),
        StructField("Total_Amount", DoubleType(), True),
    ])
    data = [
        ("Prod A", "2024-04-01", 2, 100.0),
        ("Prod B", "2024-04-02", 1, 50.0),
        ("Prod C", "2024-04-03", 0, -10.0),  # ligne invalide (quantité 0, montant négatif)
    ]
    return spark.createDataFrame(data, schema)


def make_catalog_df(spark):
    schema = StructType([
        StructField("Nom_Produit_Anglais", StringType(), True),
        StructField("Nom_Produit_Francais", StringType(), True),
        StructField("Catégorie_Francais", StringType(), True),
    ])
    data = [
        ("Prod A", "Produit A FR", "Catégorie1"),
        ("Prod B", "Produit B FR", "Catégorie2"),
    ]
    return spark.createDataFrame(data, schema)


def test_harmonize_and_cast_and_parse_dates(spark, config):
    cfg = config.copy()

    # ensure mapping and target_schema exist for the test
    cfg["silver"]["column_mappings"] = {
        "us_like": {
            "Product_Name": "Nom_Produit",
            "Sale_Date": "Date_Vente",
            "Quantity": "Quantité",
            "Total_Amount": "Montant_Total"
        }
    }
    cfg["silver"]["target_schema"] = {
        "Nom_Produit": {"type": "string"},
        "Date_Vente": {"type": "date"},
        "Quantité": {"type": "integer"},
        "Montant_Total": {"type": "decimal(10,2)"}
    }
    cfg["silver"]["date_format"] = "yyyy-MM-dd"
    cfg["silver"]["critical_columns"] = ["Nom_Produit", "Date_Vente", "Quantité"]
    cfg["silver"]["technical_columns"] = ["_silver_ingestion_ts", "_source_boutique"]
    cfg["silver"]["validation_rules"] = {"montant_total_positive": True, "quantite_positive": True}

    bronze_df = make_bronze_df(spark)

    # Harmonize
    df_h = harmonize_columns(bronze_df, cfg, "paris")
    assert "Nom_Produit" in df_h.columns
    assert "Product_Name" not in df_h.columns

    # Cast according to schema (dates handled separately)
    df_cast = cast_columns_from_schema(df_h, cfg["silver"]["target_schema"])
    # Quantité must be integer type
    assert dict(df_cast.dtypes)["Quantité"] in ("int", "bigint")

    # Parse dates
    df_dates = parse_dates(df_cast, cfg)
    # ensure Date_Vente values are date objects (or None)
    rows = df_dates.select("Date_Vente").collect()
    assert all(isinstance(r.Date_Vente, date) or r.Date_Vente is None for r in rows)


def test_translate_and_metadata_and_select_and_validate(spark, config):
    cfg = config.copy()
    # mappings / target_schema as in previous test
    cfg["silver"]["column_mappings"] = {
        "us_like": {
            "Product_Name": "Nom_Produit",
            "Sale_Date": "Date_Vente",
            "Quantity": "Quantité",
            "Total_Amount": "Montant_Total"
        }
    }
    cfg["silver"]["target_schema"] = {
        "Nom_Produit": {"type": "string"},
        "Date_Vente": {"type": "date"},
        "Quantité": {"type": "integer"},
        "Montant_Total": {"type": "float"}
    }
    cfg["silver"]["date_format"] = "yyyy-MM-dd"
    cfg["silver"]["critical_columns"] = ["Nom_Produit", "Date_Vente", "Quantité"]
    cfg["silver"]["technical_columns"] = ["_silver_ingestion_ts", "_source_boutique"]
    cfg["silver"]["validation_rules"] = {"montant_total_positive": True, "quantite_positive": True}

    bronze_df = make_bronze_df(spark)
    catalog_df = make_catalog_df(spark)

    # Harmonize -> cast -> dates
    df_h = harmonize_columns(bronze_df, cfg, "paris")
    df_cast = cast_columns_from_schema(df_h, cfg["silver"]["target_schema"])
    df_dates = parse_dates(df_cast, cfg)

    # Translate
    df_trans = translate_products(df_dates, catalog_df, cfg)
    names = [r.Nom_Produit for r in df_trans.select("Nom_Produit").collect()]
    assert "Produit A FR" in names and "Produit B FR" in names

    # Add boutique metadata
    boutique_cfg = {"currency": "EUR", "country": "France", "city": "Paris"}
    df_meta = add_boutique_metadata(df_trans, "paris", boutique_cfg)
    cols = df_meta.columns
    assert "Devise" in cols and "Ville" in cols and "Pays" in cols and "Nom_Boutique" in cols

    # Select final columns (should not raise)
    df_final = select_final_columns(df_meta, cfg)
    assert all(c in df_final.columns for c in ["Nom_Produit", "Date_Vente", "Quantité", "Montant_Total"])

    # Validate data: should remove the invalid line (quantité 0 or montant <= 0)
    before = df_final.count()
    df_valid = validate_data(df_final, cfg)
    after = df_valid.count()
    assert after < before
