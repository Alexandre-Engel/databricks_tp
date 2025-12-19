from typing import List, Optional
from sales_pipeline.utils.spark_session import (
    get_spark_session,
    create_databases_if_not_exist,
    reset_databases
)
from sales_pipeline.utils.config_loader import load_config
from sales_pipeline.bronze.ingestion import ingest_data
from sales_pipeline.silver.cleaning import clean_data
from sales_pipeline.gold.aggregation import aggregate_data


def main(
    reset: bool = False,
    config_path: Optional[str] = None,
    cities: Optional[List[str]] = None
) -> None:
    """
    Point d'entrée principal du pipeline de ventes.
    """

    print("=" * 80)
    print("🚀 PIPELINE DE TRAITEMENT DES VENTES")
    print("=" * 80)

    print("\n📌 Chargement de la configuration")
    config = load_config(config_path)

    print(f"   - Raw data path : {config['paths']['raw_data_base']}")
    print(f"   - Boutiques     : {', '.join(config['boutiques'].keys())}")

    print("\n📌 Initialisation de Spark")
    spark = get_spark_session("SalesPipeline")

    print("\n📌 Initialisation des bases")
    create_databases_if_not_exist(spark, config)

    if reset:
        print("⚠️ RESET des tables activé")
        reset_databases(spark, config)

    print("\n🥉 BRONZE - INGESTION")
    bronze_tables = ingest_data(spark, cities)

    print("\n🥈 SILVER - NETTOYAGE")
    silver_df = clean_data(spark, cities)

    print("\n🥇 GOLD - AGRÉGATIONS")
    gold_tables = aggregate_data(spark)

    print("\n✅ PIPELINE TERMINÉ AVEC SUCCÈS")
