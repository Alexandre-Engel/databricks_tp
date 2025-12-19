# Silver Layer - Nettoyage et Standardisation

## 🎯 Objectif
Nettoyage, harmonisation et standardisation des données Bronze.

## 🔧 Transformations appliquées

1. **Harmonisation des colonnes** (FR/EN → FR)
2. **Parsing des dates** (format configurable)
3. **Cast des types** (selon schéma cible)
4. **Traduction des produits** (via catalogue)
5. **Enrichissement métadonnées** (devise, ville, pays)
6. **Validation métier** (montants/quantités positifs)

## 📊 Table créée
- `silver_sales.all_boutiques` : Fusion de toutes les boutiques

## 🔍 Exemple
```python
from sales_pipeline.silver.cleaning import clean_data
from sales_pipeline.utils.spark_session import get_spark_session

spark = get_spark_session()
df_silver = clean_data(spark, cities=["paris", "tokyo"])
```