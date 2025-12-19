from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col, lit, to_date, when,
    current_timestamp, monotonically_increasing_id
)
from pyspark.sql.types import (
    IntegerType, DecimalType, FloatType, 
    DateType, StringType, LongType
)
from sales_pipeline.utils.config_loader import load_config
from sales_pipeline.utils.file_discovery import get_table_name


def get_spark_type(type_string: str):
    """
    Convertit une chaîne de type (depuis config) en type PySpark.
    
    Args:
        type_string: Type au format string (ex: "integer", "decimal(10,2)")
    
    Returns:
        Type PySpark correspondant
    """
    type_mapping = {
        "integer": IntegerType(),
        "long": LongType(),
        "float": FloatType(),
        "double": FloatType(),
        "string": StringType(),
        "date": DateType(),
        "decimal(10,2)": DecimalType(10, 2)
    }
    
    return type_mapping.get(type_string.lower(), StringType())


def harmonize_columns(df: DataFrame, config: dict, city: str) -> DataFrame:
    """
    Harmonise les noms de colonnes selon le mapping défini dans la config.
    100% config-driven.
    """
    column_mappings = config["silver"]["column_mappings"]

    df_columns = df.columns
    
    mapping = None
    
    for mapping_name, mapping_dict in column_mappings.items():
        source_cols = list(mapping_dict.keys())
        matches = sum(1 for col in source_cols if col in df_columns)
        
        if matches >= len(source_cols) * 0.5:
            mapping = mapping_dict
            print(f"    📋 Schéma détecté: {mapping_name}")
            break
    
    if not mapping:
        raise Exception(f"{city}: Impossible de détecter le schéma source. Colonnes: {df_columns}")

    for source_col, target_col in mapping.items():
        if source_col in df.columns:
            df = df.withColumnRenamed(source_col, target_col)
    
    return df


def cast_columns_from_schema(df: DataFrame, target_schema: dict) -> DataFrame:
    """
    Caste les colonnes selon le schéma cible défini dans la config.
    100% config-driven.
    
    Args:
        df: DataFrame à caster
        target_schema: Schéma cible depuis config['silver']['target_schema']
    
    Returns:
        DataFrame avec les types corrects
    """
    for col_name, col_config in target_schema.items():
        if col_name in df.columns:
            target_type = get_spark_type(col_config["type"])
            
            if col_config["type"] == "date":
                continue
            else:
                df = df.withColumn(col_name, col(col_name).cast(target_type))
    
    return df


def parse_dates(df: DataFrame, config: dict) -> DataFrame:
    """
    Parse les colonnes de dates selon le format défini dans la config.
    
    Args:
        df: DataFrame
        config: Configuration complète
    
    Returns:
        DataFrame avec dates parsées
    """
    date_format = config["silver"]["date_format"]
    
    date_columns = [
        col_name for col_name, col_config in config["silver"]["target_schema"].items()
        if col_config["type"] == "date" and col_name in df.columns
    ]
    
    for date_col in date_columns:
        df = df.withColumn(
            f"{date_col}_temp",
            to_date(col(date_col), date_format)
        )
        
        df = df.withColumn(
            date_col,
            when(col(f"{date_col}_temp").isNotNull(), col(f"{date_col}_temp"))
            .otherwise(to_date(col(date_col), "yyyy-MM-dd"))
        ).drop(f"{date_col}_temp")
        
        df = df.withColumn(date_col, col(date_col).cast(DateType()))
    
    return df


def translate_products(df: DataFrame, catalog: DataFrame, config: dict) -> DataFrame:
    """
    Traduit les noms de produits et catégories en utilisant le catalogue.
    Args:
        df: DataFrame des ventes
        catalog: DataFrame du catalogue
        config: Configuration
    Returns:
        DataFrame avec produits traduits
    """
    catalog_clean = catalog.select(
        "Nom_Produit_Anglais",
        "Nom_Produit_Francais",
        "Catégorie_Francais"
    ).dropDuplicates(["Nom_Produit_Anglais"])

    df_joined = df.join(
        catalog_clean,
        df["Nom_Produit"] == catalog_clean["Nom_Produit_Anglais"],
        "left"
    )

    df_joined = df_joined.withColumn(
        "Nom_Produit",
        when(col("Nom_Produit_Francais").isNotNull(), col("Nom_Produit_Francais"))
        .otherwise(col("Nom_Produit"))
    )

    df_joined = df_joined.withColumn(
        "Catégorie",
        when(col("Catégorie_Francais").isNotNull(), col("Catégorie_Francais"))
        .otherwise(lit("Inconnue"))
    )

    cols_to_drop = [c for c in ["Nom_Produit_Anglais", "Nom_Produit_Francais", "Catégorie_Francais"] if c in df_joined.columns]
    if cols_to_drop:
        df_joined = df_joined.drop(*cols_to_drop)

    return df_joined


def add_boutique_metadata(df: DataFrame, boutique_key: str, boutique_config: dict) -> DataFrame:
    """
    Ajoute les métadonnées de la boutique (devise, ville, pays).
    100% config-driven.
    
    Args:
        df: DataFrame
        boutique_key: Clé de la boutique (ex: "paris")
        boutique_config: Config de la boutique
    
    Returns:
        DataFrame enrichi
    """
    devise = boutique_config.get("currency", "unknown")
    pays = boutique_config.get("country", "unknown")
    ville = boutique_config.get("city", boutique_key.title())
    
    df = (
        df
        .withColumn("Devise", lit(devise).cast(StringType()))
        .withColumn("Ville", lit(ville).cast(StringType()))
        .withColumn("Pays", lit(pays).cast(StringType()))
        .withColumn("Nom_Boutique", lit(f"boutique_{boutique_key}").cast(StringType()))
    )
    
    return df


def add_technical_columns(df: DataFrame, boutique_key: str) -> DataFrame:
    """
    Ajoute les colonnes techniques.
    
    Args:
        df: DataFrame
        boutique_key: Clé de la boutique
    
    Returns:
        DataFrame avec colonnes techniques
    """
    df = (
        df
        .withColumn("_silver_ingestion_ts", current_timestamp())
        .withColumn("_source_boutique", lit(boutique_key).cast(StringType()))
    )
    
    return df


def select_final_columns(df: DataFrame, config: dict) -> DataFrame:
    """
    Sélectionne les colonnes finales dans l'ordre défini par la config.
    100% config-driven.
    
    Args:
        df: DataFrame
        config: Configuration
    
    Returns:
        DataFrame avec colonnes sélectionnées
    """
    business_columns = list(config["silver"]["target_schema"].keys())
    
    technical_columns = config["silver"].get("technical_columns", [])
    
    final_columns = [col for col in business_columns if col in df.columns]
    final_columns += [col for col in technical_columns if col in df.columns]
    
    critical_columns = config["silver"]["critical_columns"]
    missing_critical = [col for col in critical_columns if col not in df.columns]
    
    if missing_critical:
        raise Exception(f"Colonnes critiques manquantes: {missing_critical}")
    
    return df.select(*final_columns)


def validate_data(df: DataFrame, config: dict) -> DataFrame:
    """
    Valide les données selon les règles définies dans la config.
    100% config-driven.
    
    Args:
        df: DataFrame à valider
        config: Configuration
    
    Returns:
        DataFrame validé
    """
    initial_count = df.count()
    
    critical_columns = config["silver"]["critical_columns"]
    
    for col_name in critical_columns:
        if col_name in df.columns:
            before = df.count()
            df = df.filter(col(col_name).isNotNull())
            after = df.count()
            if before > after:
                print(f"    ⚠️ {before - after} lignes supprimées (null dans {col_name})")
    
    validation_rules = config["silver"].get("validation_rules", {})
    
    if validation_rules.get("montant_total_positive"):
        before = df.count()
        df = df.filter(col("Montant_Total") > 0)
        after = df.count()
        if before > after:
            print(f"    ⚠️ {before - after} lignes supprimées (Montant_Total <= 0)")
    
    if validation_rules.get("quantite_positive"):
        before = df.count()
        df = df.filter(col("Quantité") > 0)
        after = df.count()
        if before > after:
            print(f"    ⚠️ {before - after} lignes supprimées (Quantité <= 0)")
    
    final_count = df.count()
    removed = initial_count - final_count
    
    if removed > 0:
        print(f"    📊 Total lignes supprimées: {removed} ({removed*100/initial_count:.1f}%)")
    
    return df


def clean_and_standardize(
    df: DataFrame,
    catalog: DataFrame,
    boutique_key: str,
    boutique_config: dict,
    config: dict
) -> DataFrame:
    """
    Pipeline complet de nettoyage et standardisation pour une boutique.
    100% config-driven - Toute la logique vient de config.yaml.
    
    Args:
        df: DataFrame Bronze de la boutique
        catalog: DataFrame du catalogue
        boutique_key: Identifiant de la boutique
        boutique_config: Configuration spécifique de la boutique
        config: Configuration globale
    
    Returns:
        DataFrame standardisé (Silver)
    """
    print(f"    1️⃣ Harmonisation des colonnes...")
    df = harmonize_columns(df, config, boutique_key)
    
    print(f"    2️⃣ Parsing des dates (format: {config['silver']['date_format']})...")
    df = parse_dates(df, config)
    
    print(f"    3️⃣ Cast des types selon target_schema...")
    df = cast_columns_from_schema(df, config["silver"]["target_schema"])
    
    print(f"    4️⃣ Traduction des produits...")
    df = translate_products(df, catalog, config)
    
    print(f"    5️⃣ Ajout des métadonnées boutique...")
    df = add_boutique_metadata(df, boutique_key, boutique_config)
    
    print(f"    6️⃣ Ajout des colonnes techniques...")
    df = add_technical_columns(df, boutique_key)
    
    print(f"    7️⃣ Sélection des colonnes finales...")
    df = select_final_columns(df, config)
    
    print(f"    8️⃣ Validation des données...")
    df = validate_data(df, config)
    
    return df


def clean_data(spark: SparkSession, cities: list = None) -> DataFrame:
    """
    Pipeline Silver complet : nettoyage et standardisation de toutes les boutiques.
    100% config-driven.
    
    Args:
        spark: SparkSession
        cities: Liste des boutiques à traiter (None = toutes)
    
    Returns:
        DataFrame Silver consolidé
    """
    config = load_config()

    print("🥈 === SILVER LAYER - Standardisation ===")
    print("📋 Mode: 100% Config-Driven (Industriel)\n")

    output_table = get_table_name(config, "silver", "all_boutiques")
    try:
        spark.sql(f"DROP TABLE IF EXISTS {output_table}")
        print(f"🗑️ Table {output_table} supprimée (évite conflits de schéma)\n")
    except Exception as e:
        print(f"⚠️ Impossible de supprimer {output_table}: {e}\n")

    catalog_table = get_table_name(config, "bronze", "catalogue")
    catalog = spark.table(catalog_table)

    if cities is None:
        cities = list(config["boutiques"].keys())
    
    print(f"🏪 Boutiques à traiter: {', '.join(cities)}\n")

    cleaned_dfs = []

    for city in cities:
        print(f"🧹 Traitement de {city.upper()}")

        bronze_table = get_table_name(config, "bronze", city)
        df_bronze = spark.table(bronze_table)
        
        initial_count = df_bronze.count()
        print(f"    📥 {initial_count} lignes en entrée")

        df_clean = clean_and_standardize(
            df=df_bronze,
            catalog=catalog,
            boutique_key=city,
            boutique_config=config["boutiques"][city],
            config=config
        )

        final_count = df_clean.count()
        print(f"    ✅ {final_count} lignes en sortie\n")
        
        cleaned_dfs.append(df_clean)

    print("🔗 Union des boutiques...")
    silver_df = cleaned_dfs[0]
    for df in cleaned_dfs[1:]:
        silver_df = silver_df.unionByName(df, allowMissingColumns=False)

    print("🔢 Génération de l'ID technique Silver...")
    silver_df = silver_df.withColumn("ID_Vente", monotonically_increasing_id())

    all_columns = list(config["silver"]["target_schema"].keys())
    technical_cols = config["silver"].get("technical_columns", [])
    
    if "ID_Vente" in all_columns:
        all_columns.remove("ID_Vente")
        all_columns = ["ID_Vente"] + all_columns
    
    final_columns = [col for col in all_columns if col in silver_df.columns]
    final_columns += [col for col in technical_cols if col in silver_df.columns]
    
    silver_df = silver_df.select(*final_columns)

    print("\n📋 Schéma Silver final:")
    silver_df.printSchema()

    print(f"\n💾 Écriture dans {output_table}...")
    silver_df.write.mode("overwrite").saveAsTable(output_table)

    total_count = silver_df.count()
    print(f"✅ Silver créée : {output_table}")
    print(f"📊 Total lignes : {total_count}")
    
    print("\n📊 Répartition par boutique:")
    silver_df.groupBy("Nom_Boutique").count().orderBy("Nom_Boutique").show()

    return silver_df