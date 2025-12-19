from pyspark.sql import SparkSession


def get_spark_session(app_name: str = "SalesPipeline") -> SparkSession:
    """
    Récupère la SparkSession existante (Databricks)
    ou en crée une nouvelle si nécessaire.
    """
    try:
        spark = SparkSession.getActiveSession()
        if spark is not None:
            return spark

        return SparkSession.builder.appName(app_name).getOrCreate()

    except Exception as e:
        raise RuntimeError(f"Impossible d'initialiser SparkSession: {e}")

def create_databases_if_not_exist(spark: SparkSession, config: dict):
    """
    Crée les bases de données Bronze, Silver, Gold si elles n'existent pas.
    
    Args:
        spark: SparkSession
        config: Configuration
    """
    databases = [
        config['database']['bronze'],
        config['database']['silver'],
        config['database']['gold']
    ]
    
    for db in databases:
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}")
        print(f"✅ Database {db} prête")

def reset_databases(spark, config):
    for layer in ["bronze", "silver", "gold"]:
        db = config["database"][layer]
        print(f"🧹 Suppression des tables de {db}")
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")
        spark.sql(f"CREATE DATABASE {db}")

