import pytest
from sales_pipeline.bronze.ingestion import get_sales_files_config

def test_get_sales_files_config(config):
    files = get_sales_files_config(config, "paris")
    
    assert isinstance(files, list)
    assert len(files) > 0
    assert "filename" in files[0]
    assert "month" in files[0]

def test_ingest_boutique_data_returns_df(spark, config):
    from sales_pipeline.bronze.ingestion import ingest_boutique_data
    
    df = ingest_boutique_data(
        spark=spark,
        config=config,
        city="paris"
    )
    
    assert df is not None
    assert df.count() > 0
    assert "_boutique" in df.columns
    assert "_ingestion_timestamp" in df.columns

def test_bronze_schema_minimum(spark, config):
    from sales_pipeline.bronze.ingestion import ingest_boutique_data
    
    df = ingest_boutique_data(spark, config, "new_york")
    
    expected_cols = {
        "_boutique",
        "_ingestion_timestamp",
        "_source_file"
    }
    
    assert expected_cols.issubset(set(df.columns))
