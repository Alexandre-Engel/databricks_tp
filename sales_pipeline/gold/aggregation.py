from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col, lit, sum as _sum, avg, count, min as _min, max as _max,
    year, month, round as _round, when
)
from sales_pipeline.utils.config_loader import load_config
from sales_pipeline.utils.file_discovery import get_table_name


def convert_to_eur(df: DataFrame, config: dict) -> DataFrame:
    """
    Convertit tous les montants en EUR selon les taux définis dans la config.
    100% config-driven.
    
    Args:
        df: DataFrame avec colonne Montant_Total et Devise
        config: Configuration complète
    
    Returns:
        DataFrame avec montants convertis en EUR
    """
    currency_rates = config['gold']['currency_rates']
    
    print(f"💱 Conversion des devises en EUR...")
    print(f"    Taux: {currency_rates}")
    
    conversion_expr = col("Montant_Total")
    
    for devise, rate in currency_rates.items():
        if devise != 'EUR':
            conversion_expr = when(
                col("Devise") == devise,
                col("Montant_Total") * lit(rate)
            ).otherwise(conversion_expr)
    
    df_converted = df.withColumn("Montant_Total", conversion_expr) \
                     .withColumn("Montant_Total", _round(col("Montant_Total"), 2)) \
                     .withColumn("Devise", lit('EUR'))
    
    original_sum = df.agg(_sum("Montant_Total")).collect()[0][0]
    converted_sum = df_converted.agg(_sum("Montant_Total")).collect()[0][0]
    
    print(f"    ✅ Montant total avant conversion: {original_sum:,.2f}")
    print(f"    ✅ Montant total après conversion: {converted_sum:,.2f} EUR\n")
    
    return df_converted


def parse_group_by_expression(expr: str, df: DataFrame):
    """
    Parse une expression de GROUP BY depuis la config.
    Supporte les fonctions comme year(), month(), etc.
    
    Args:
        expr: Expression string (ex: "year(Date_Vente)" ou "Nom_Boutique")
        df: DataFrame pour évaluation
    
    Returns:
        Expression PySpark
    """
    if expr.startswith("year(") and expr.endswith(")"):
        col_name = expr[5:-1]
        return year(col(col_name)).alias("annee")
    
    elif expr.startswith("month(") and expr.endswith(")"):
        col_name = expr[6:-1]
        return month(col(col_name)).alias("mois")
    
    else:
        return col(expr)


def parse_metric_expression(metric_config: dict):
    """
    Parse une métrique depuis la config et retourne l'expression PySpark.
    
    Args:
        metric_config: Configuration de la métrique
            Ex: {"type": "sum", "column": "Montant_Total", "alias": "CA_Total"}
    
    Returns:
        Expression PySpark d'agrégation
    """
    metric_type = metric_config["type"]
    column_name = metric_config["column"]
    alias_name = metric_config.get("alias", f"{metric_type}_{column_name}")
    
    if metric_type == "sum":
        expr = _sum(col(column_name))
    elif metric_type == "avg":
        expr = avg(col(column_name))
    elif metric_type == "count":
        expr = count(col(column_name))
    elif metric_type == "min":
        expr = _min(col(column_name))
    elif metric_type == "max":
        expr = _max(col(column_name))
    else:
        raise ValueError(f"Type de métrique non supporté: {metric_type}")
    
    if "Montant" in column_name or "Prix" in column_name or alias_name.startswith("CA"):
        expr = _round(expr, 2)
    
    return expr.alias(alias_name)


def parse_order_by_expression(order_config, df: DataFrame):
    """
    Parse une expression ORDER BY depuis la config.
    
    Args:
        order_config: Soit un string (colonne), soit un dict avec "column" et "direction"
        df: DataFrame
    
    Returns:
        Expression PySpark pour ORDER BY
    """
    if isinstance(order_config, str):
        return parse_group_by_expression(order_config, df)
    
    elif isinstance(order_config, dict):
        column = order_config["column"]
        direction = order_config.get("direction", "asc")
        
        col_expr = col(column)
        
        if direction == "desc":
            return col_expr.desc()
        else:
            return col_expr.asc()
    
    return col(str(order_config))


def create_aggregation(df: DataFrame, agg_config: dict) -> DataFrame:
    """
    Crée une agrégation selon la configuration fournie.
    100% config-driven - aucune logique métier codée en dur.
    
    Args:
        df: DataFrame source (Silver)
        agg_config: Configuration de l'agrégation
    
    Returns:
        DataFrame agrégé
    """
    agg_name = agg_config["name"]
    
    group_by_exprs = [
        parse_group_by_expression(expr, df) 
        for expr in agg_config["group_by"]
    ]
    
    metric_exprs = [
        parse_metric_expression(metric) 
        for metric in agg_config["metrics"]
    ]
    
    df_agg = df.groupBy(*group_by_exprs).agg(*metric_exprs)
    
    if "order_by" in agg_config:
        order_exprs = [
            parse_order_by_expression(order, df_agg)
            for order in agg_config["order_by"]
        ]
        df_agg = df_agg.orderBy(*order_exprs)
    
    if "limit" in agg_config:
        df_agg = df_agg.limit(agg_config["limit"])
    
    return df_agg


def aggregate_data(spark: SparkSession, custom_aggregations: list = None) -> dict:
    """
    Crée toutes les tables d'agrégation Gold selon la configuration.
    100% config-driven - Toute la logique vient de config.yaml.
    
    Args:
        spark: SparkSession active
        custom_aggregations: Agrégations personnalisées (optionnel)
    
    Returns:
        dict: Dictionnaire des DataFrames Gold créés
    """
    config = load_config()
    gold_tables = {}
    
    print("🥇 === GOLD LAYER - Agrégations ===")
    print("📋 Mode: 100% Config-Driven (Industriel)\n")
    
    silver_table = get_table_name(config, 'silver', 'all_boutiques')
    print(f"📥 Chargement depuis {silver_table}...")
    
    df_silver = spark.table(silver_table)
    total_rows = df_silver.count()
    
    print(f"✅ {total_rows:,} lignes chargées\n")
    
    df_silver_eur = convert_to_eur(df_silver, config)
    
    aggregations = custom_aggregations or config['gold']['aggregations']
    
    print(f"📊 {len(aggregations)} agrégations à créer\n")
    
    for i, agg_config in enumerate(aggregations, 1):
        agg_name = agg_config['name']
        agg_desc = agg_config.get('description', 'Pas de description')
        
        print(f"[{i}/{len(aggregations)}] 📈 {agg_name}")
        print(f"    💬 {agg_desc}")
        
        try:
            df_agg = create_aggregation(df_silver_eur, agg_config)
            
            table_name = get_table_name(config, 'gold', agg_name)
            
            df_agg.write.mode("overwrite").saveAsTable(table_name)
            
            gold_tables[agg_name] = df_agg
            
            row_count = df_agg.count()
            print(f"    ✅ {row_count:,} lignes → {table_name}\n")
            
        except Exception as e:
            print(f"    ❌ Erreur: {e}\n")
            continue
    
    print("=" * 80)
    print(f"✅ Gold layer completed")
    print(f"📊 {len(gold_tables)}/{len(aggregations)} tables créées avec succès")
    print("=" * 80)
    
    print("\n📋 Aperçu des tables Gold:\n")
    for table_name, df in gold_tables.items():
        print(f"--- {table_name} ---")
        df.show(5, truncate=False)
        print()
    
    return gold_tables