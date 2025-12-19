# Gold Layer - Agrégations

## 🎯 Objectif
Création de tables agrégées pour l'analyse métier.

## 📊 Agrégations créées (100% config-driven)

1. **Chiffre d'affaires global** (par mois)
2. **CA par boutique** (par mois)
3. **Top produits par quantité**
4. **Top produits par CA**
5. **Performance par catégorie**

## 🔧 Fonctionnalités

- Conversion automatique en EUR
- Agrégations définies dans `config.yaml`
- Métriques personnalisables (sum, avg, count, min, max)

## 🔍 Exemple
```python
from sales_pipeline.gold.aggregation import aggregate_data
from sales_pipeline.utils.spark_session import get_spark_session

spark = get_spark_session()
tables = aggregate_data(spark)
```