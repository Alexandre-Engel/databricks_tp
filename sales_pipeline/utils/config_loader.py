import yaml
import os
from typing import Optional


def load_config(config_path: Optional[str] = None) -> dict:
    """
    Charge la configuration YAML du pipeline.

    Priorité :
    1️⃣ Si un chemin est fourni → config externe (prod / tests / jobs)
    2️⃣ Sinon → config embarquée dans le package (dev / notebook)

    Args:
        config_path (str, optional): Chemin vers un fichier config.yaml externe

    Returns:
        dict: Configuration complète

    Raises:
        RuntimeError: si aucun fichier de configuration n'est trouvé
    """

    if config_path:
        if not os.path.exists(config_path):
            raise RuntimeError(f"❌ Fichier de configuration introuvable: {config_path}")

        return _load_yaml(config_path)

    current_dir = os.path.dirname(os.path.abspath(__file__))
    packaged_config_path = os.path.join(
        current_dir,
        "..",
        "config",
        "config.yaml"
    )

    if not os.path.exists(packaged_config_path):
        raise RuntimeError(
            "❌ Aucun fichier config.yaml trouvé.\n"
            f"Chemin attendu: {packaged_config_path}"
        )

    return _load_yaml(packaged_config_path)


def _load_yaml(path: str) -> dict:
    """
    Charge un fichier YAML et retourne son contenu.

    Args:
        path (str): Chemin du fichier YAML

    Returns:
        dict
    """
    try:
        with open(path, "r", encoding="utf-8") as f:
            return yaml.safe_load(f)
    except Exception as e:
        raise RuntimeError(f"❌ Erreur lors du chargement du fichier YAML {path}: {e}")
