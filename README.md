# Sales Pipeline - Projet de Traitement de Données Spark

## 📋 Description

Projet Python industrialisé pour le traitement de données de ventes avec Apache Spark, suivant une architecture médaillon (Bronze → Silver → Gold).

**Auteur**: Alexandre Engel (aengel@aubay.com)  
**Version**: 1.0.0

## 🏗️ Architecture

Le projet suit une architecture en couches (Medallion Architecture) :

```
sales_pipeline/
├── bronze/          # Ingestion des données brutes
├── silver/          # Nettoyage et transformation des données
├── gold/            # Agrégations et données finales
├── config/          # Configuration (config.yaml)
└── utils/           # Utilitaires (logger, config loader, file discovery, spark session)
```

## 🚀 Installation

### Prérequis
- Python >= 3.10
- Apache Spark

### Installation locale
```bash
pip install -e .
```

### Installation sur Databricks
Utilisez le notebook `package.ipynb` qui installe le package et configure les widgets pour l'exécution.

## 📦 Dépendances

- **pyspark** : Traitement distribué des données
- **pyyaml** : Gestion de la configuration
- **pytest** : Tests unitaires (dev)

## 🎯 Utilisation

**Options** :
- `--reset` : Réinitialise les tables avant l'exécution
- `--config-path` : Chemin vers un fichier de configuration personnalisé
- `--cities` : Liste de villes à traiter (séparées par des virgules)

### Sur Databricks
Utilisez le notebook `package.py` qui :
1. Installe le package en mode éditable
2. Configure les widgets Databricks (reset, config_path, cities)
3. Lance le pipeline avec les paramètres fournis

## ⚙️ Configuration

Configuration centralisée via `config.yaml` :
- Boutiques
- Devises & taux de conversion
- Schémas cibles Silver
- Règles de validation
- Paramètres d’ingestion

Le fichier de configuration peut être externe au projet et spécifié (voir ci-dessus)

## 🧪 Tests

Le projet inclut des tests unitaires pour chaque couche :

```bash
pytest tests -v
```

Vous pouvez aussi lancer le notebook `test.ipynb`

Structure des tests :
- `test_bronze_ingestion.py` : Tests d'ingestion des données brutes
- `test_silver.py` : Tests de nettoyage et transformation
- `test_gold.py` : Tests des agrégations

## 📁 Structure du Projet

```
sales_pipeline/
├── sales_pipeline/         # Code source principal
│   ├── bronze/             # Ingestion des données
│   ├── silver/             # Nettoyage et transformation
│   ├── gold/               # Agrégations finales
│   ├── config/             # Fichiers de configuration
│   ├── utils/              # Fonctions utilitaires
│   └── main.py             # Point d'entrée principal
├── tests/                  # Tests unitaires
├── package.py              # Notebook Databricks pour installation
├── pyproject.toml          # Configuration du package
├── requirements.txt        # Requirements du projet
└── README.md               # Documentation
```

## ⚙️ Configuration

La configuration se fait via le fichier `config/config.yaml`. Il permet de définir :
- Chemins des données sources
- Paramètres de traitement
- Configuration Spark
- Schémas des tables

## 🔧 Développement

Ce projet est conçu pour être :
- **Packagé** : Installation via pip avec point d'entrée CLI
- **Testable** : Suite de tests complète avec pytest
- **Configurable** : Configuration externalisée en YAML
- **Modulaire** : Séparation claire des responsabilités par couche
