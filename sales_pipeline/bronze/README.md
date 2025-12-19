# Bronze Layer - Ingestion

## 🎯 Objectif
Ingestion des données brutes depuis les fichiers sources vers les tables Bronze.

## 📥 Données ingérées
- Fichiers de ventes par boutique (CSV)
- Catalogue produits

## 🔧 Fonctions principales

### `ingest_data(spark, cities=None)`
Point d'entrée principal de l'ingestion.

**Paramètres** :
- `spark` : SparkSession active
- `cities` : Liste des villes à ingérer (None = toutes)

**Retour** : Dictionnaire des DataFrames créés

### `ingest_boutique_data(spark, config, city, logger)`
Ingère les données d'une boutique selon la configuration.

**Mode** : Config-driven (fichiers listés dans `config.yaml`)

## 📊 Tables créées
- `bronze_sales.paris`
- `bronze_sales.new_york`
- `bronze_sales.tokyo`
- ...
- `bronze_sales.catalogue`

## 🔍 Exemple
```python
from sales_pipeline.bronze.ingestion import ingest_data
from sales_pipeline.utils.spark_session import get_spark_session

spark = get_spark_session()
tables = ingest_data(spark, cities=["paris"])
```