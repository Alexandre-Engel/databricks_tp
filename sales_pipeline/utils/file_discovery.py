def get_table_name(config: dict, layer: str, entity: str) -> str:
    """
    Construit le nom de table selon la convention.
    
    Args:
        config: Configuration
        layer: Nom de la couche (bronze, silver, gold)
        entity: Nom de l'entité (new_york, paris, catalogue, etc.)
    
    Returns:
        str: Nom complet de la table
    """
    database = config['database'][layer]
    return f"{database}.{entity}"