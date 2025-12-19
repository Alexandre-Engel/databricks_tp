from typing import Dict, List
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import lit, current_timestamp
from functools import reduce
from sales_pipeline.utils.config_loader import load_config
from sales_pipeline.utils.logger import get_logger
import logging

def get_sales_files_config(config: dict, city: str) -> List[dict]:
    """
    Retourne la liste des fichiers à ingérer depuis la configuration.
    Cette approche est plus explicite et professionnelle.
    
    Args:
        config: Configuration
        city: Nom de la ville
    
    Returns:
        list: Liste des fichiers avec leurs métadonnées
    """
    return config['boutiques'][city].get('files', [])

def ingest_boutique_data(spark: SparkSession, config: dict, city: str, logger=None) -> DataFrame:
    """
    Ingère toutes les données d'une boutique.
    Version serverless : utilise une configuration explicite des fichiers.
    
    Args:
        spark: SparkSession
        config: Configuration
        city: Nom de la ville
        logger: Logger
    
    Returns:
        DataFrame: Données consolidées de la boutique
    """
    if logger is None:
        logger = logging.getLogger(__name__)

    base_path = config['paths']['raw_data_base']

    files_config = get_sales_files_config(config, city)

    if not files_config:
        logger.warning(f"⚠️ Pas de fichiers configurés pour {city}, utilisation du pattern wildcard")
        return ingest_boutique_data_wildcard(spark, config, city)
    
    dfs = []
    
    for file_info in files_config:
        file_path = f"{base_path}/boutique_{city}/{file_info['filename']}"
        logger.info(f"Lecture de {file_info['filename']}...")
        
        try:
            df = spark.read.format(config['ingestion']['file_format']) \
                .options(**config['ingestion']['options']) \
                .load(file_path)
            
            df = df.withColumn("_source_file", lit(file_info['filename'])) \
                   .withColumn("_ingestion_month", lit(file_info.get('month', 'unknown'))) \
                   .withColumn("_ingestion_year", lit(file_info.get('year', 'unknown'))) \
                   .withColumn("_ingestion_timestamp", current_timestamp()) \
                   .withColumn("_boutique", lit(city))
            
            dfs.append(df)
        except Exception as e:
            logger.error(f"Erreur lors de la lecture de {file_path}: {e}")
            continue
    
    if not dfs:
        logger.warning(f"Aucun fichier valide trouvé pour {city}")
        return None
    
    df_consolidated = reduce(DataFrame.unionByName, dfs)
    
    table_name = f"{config['database']['bronze']}.{city}"
    
    write_mode = config["ingestion"].get("write_mode", "overwrite")
    df_consolidated.write.mode(write_mode).saveAsTable(table_name)
    logger.info(f"{len(dfs)} fichiers ingérés dans {table_name}")
    
    return spark.table(table_name)

def ingest_boutique_data_wildcard(spark: SparkSession, config: dict, city: str, logger=None) -> DataFrame:
    """
    Alternative : ingestion avec pattern wildcard.
    Utile quand la liste des fichiers n'est pas connue à l'avance.
    
    Args:
        spark: SparkSession
        config: Configuration
        city: Nom de la ville
        logger: Logger
    
    Returns:
        DataFrame: Données consolidées
    """
    base_path = config['paths']['raw_data_base']
    pattern = f"{base_path}/boutique_{city}/*_sales_*.csv"
    
    logger.info(f"Lecture avec pattern: {pattern}")
    
    try:
        df = spark.read.format(config['ingestion']['file_format']) \
            .options(**config['ingestion']['options']) \
            .load(pattern)
        
        df = df.withColumn("_ingestion_timestamp", current_timestamp()) \
               .withColumn("_boutique", lit(city))
        
        table_name = f"{config['database']['bronze']}.{city}"
        df.write.mode("overwrite").saveAsTable(table_name)
        
        count = df.count()
        logger.info(f"{count} lignes ingérées dans {table_name}")
        
        return spark.table(table_name)
        
    except Exception as e:
        logger.error(f"Erreur lors de l'ingestion wildcard pour {city}: {e}")
        return None

def ingest_catalogue(spark: SparkSession, config: dict, logger=None) -> DataFrame:
    """
    Ingère le catalogue de produits.
    
    Args:
        spark: SparkSession
        config: Configuration
        logger: Logger
    
    Returns:
        DataFrame: Catalogue
    """
    base_path = config['paths']['raw_data_base']
    catalogue_file = config['paths']['catalogue']
    catalogue_path = f"{base_path}/{catalogue_file}"
    
    logger.info("Ingestion du catalogue...")
    
    try:
        df = spark.read.format(config['ingestion']['file_format']) \
            .options(**config['ingestion']['options']) \
            .load(catalogue_path)
        
        df = df.withColumn("_ingestion_timestamp", current_timestamp())
        
        table_name = f"{config['database']['bronze']}.catalogue"
        df.write.mode("overwrite").saveAsTable(table_name)
        
        logger.info(f"Catalogue ingéré dans {table_name}")
        return spark.table(table_name)
        
    except Exception as e:
        logger.error(f"Erreur lors de l'ingestion du catalogue: {e}")
        return None

def ingest_data(spark: SparkSession, cities: list = None) -> Dict[str, DataFrame]:
    """
    Point d'entrée principal de l'ingestion Bronze.
    
    Args:
        spark: SparkSession
        cities: Liste des villes à ingérer (optionnel)
    
    Returns:
        Dict: Dictionnaire des DataFrames créés
    """
    config = load_config()
    logger = get_logger(__name__, config["logging"]["level"])
    tables_created = {}
    
    logger.info("=== BRONZE LAYER - Ingestion ===")
    
    if cities is None:
        cities = list(config['boutiques'].keys())
    
    for city in cities:
        logger.info(f"Ingestion de {city.upper()}")
        df = ingest_boutique_data(spark, config, city, logger)
        if df is not None:
            tables_created[city] = df
    
    catalogue = ingest_catalogue(spark, config, logger)
    if catalogue is not None:
        tables_created['catalogue'] = catalogue
    
    logger.info("Bronze layer completed")
    logger.info(f"{len(tables_created)} tables créées")
    return tables_created