"""
Example usage of the HorRAGor Data Aggregator

This script demonstrates how to use the aggregator to combine data from multiple sources.
"""

from aggregator.aggregator import DataAggregator, DataLoader, DataNormalizer
import polars as pl
import logging

# Configure logging to see what's happening
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def example_basic_usage():
    """Basic usage: load all data and aggregate"""
    logger.info("\n" + "="*60)
    logger.info("EXAMPLE 1: Basic Usage")
    logger.info("="*60)
    
    # Create aggregator
    aggregator = DataAggregator()
    
    # Load data from all sources
    aggregator.load_all_sources()
    
    # Aggregate the data
    df = aggregator.aggregate()
    
    # Remove duplicates
    aggregator.remove_duplicates()
    
    # Display summary
    aggregator.summary()
    
    return aggregator


def example_custom_workflow():
    """Custom workflow: load specific sources only"""
    logger.info("\n" + "="*60)
    logger.info("EXAMPLE 2: Custom Workflow (Specific Sources)")
    logger.info("="*60)
    
    loader = DataLoader()
    normalizer = DataNormalizer()
    
    # Load only CSV and database
    csv_df = loader.load_local_csv()
    db_df = loader.load_database_data()
    
    if csv_df is not None:
        logger.info(f"\nCSV Data Shape: {csv_df.shape}")
        logger.info(f"CSV Columns: {csv_df.columns}")
    
    if db_df is not None:
        logger.info(f"\nDatabase Data Shape: {db_df.shape}")
        logger.info(f"Database Columns: {db_df.columns}")
    
    return csv_df, db_df


def example_pyspark_only():
    """Load and process PySpark data only"""
    logger.info("\n" + "="*60)
    logger.info("EXAMPLE 3: PySpark Data Only")
    logger.info("="*60)
    
    loader = DataLoader()
    
    # Load PySpark data (returns dict of dataframes)
    spark_data = loader.load_pyspark_data()
    
    if spark_data:
        logger.info(f"Loaded {len(spark_data)} PySpark datasets:")
        for name, df in spark_data.items():
            logger.info(f"  - {name}: {df.shape[0]} rows, {df.shape[1]} columns")
            logger.info(f"    Columns: {df.columns}")
    
    return spark_data


def example_data_exploration():
    """Load and explore data characteristics"""
    logger.info("\n" + "="*60)
    logger.info("EXAMPLE 4: Data Exploration")
    logger.info("="*60)
    
    aggregator = DataAggregator()
    aggregator.load_all_sources()
    df = aggregator.aggregate()
    
    # Show data info
    logger.info(f"\nAggregated Data Info:")
    logger.info(f"Shape: {df.shape}")
    logger.info(f"Memory usage: {df.estimated_size()} bytes")
    
    # Show null values per column
    logger.info(f"\nNull values per column:")
    null_counts = df.null_count().row(0)
    for col, null_count in zip(df.columns, null_counts):
        logger.info(f"  {col}: {null_count}")
    
    # Show data types
    logger.info(f"\nData types:")
    for col, dtype in zip(df.columns, df.schema.values()):
        logger.info(f"  {col}: {dtype}")


def example_export_data():
    """Aggregate and export in multiple formats"""
    logger.info("\n" + "="*60)
    logger.info("EXAMPLE 5: Export Data")
    logger.info("="*60)
    
    aggregator = DataAggregator()
    aggregator.load_all_sources()
    aggregator.aggregate()
    aggregator.remove_duplicates()
    
    # Export in multiple formats
    aggregator.to_csv("horragor_aggregated.csv")
    aggregator.to_parquet("horragor_aggregated.parquet")
    
    logger.info("\nData exported successfully!")


def example_advanced_filtering():
    """Aggregate and apply custom filters"""
    logger.info("\n" + "="*60)
    logger.info("EXAMPLE 6: Advanced Filtering")
    logger.info("="*60)
    
    aggregator = DataAggregator()
    aggregator.load_all_sources()
    df = aggregator.aggregate()
    
    # Example filters
    if 'title' in df.columns:
        # Filter by title length
        df_filtered = df.filter(pl.col('title').str.lengths() > 5)
        logger.info(f"Records with title length > 5: {len(df_filtered)}")
    
    if 'year' in df.columns:
        # Filter by year range (horror movies from 1990 onwards)
        df_recent = df.filter((pl.col('year') >= 1990) | (pl.col('release_date') >= "1990-01-01"))
        logger.info(f"Horror movies from 1990 onwards: {len(df_recent)}")


def example_data_quality_checks():
    """Perform data quality checks"""
    logger.info("\n" + "="*60)
    logger.info("EXAMPLE 7: Data Quality Checks")
    logger.info("="*60)
    
    aggregator = DataAggregator()
    aggregator.load_all_sources()
    df = aggregator.aggregate()
    
    logger.info(f"\nData Quality Report:")
    logger.info(f"Total records: {len(df)}")
    logger.info(f"Total columns: {len(df.columns)}")
    
    # Check for completely empty columns
    logger.info(f"\nEmpty columns (all nulls):")
    for col in df.columns:
        if df[col].null_count() == len(df):
            logger.info(f"  - {col}")
    
    # Check for duplicates
    before = len(df)
    df_unique = df.unique(subset=df.columns)
    duplicates = before - len(df_unique)
    logger.info(f"\nTotal exact duplicates: {duplicates}")
    
    # Check data types distribution
    logger.info(f"\nData type distribution:")
    dtype_counts = {}
    for dtype in df.schema.values():
        dtype_str = str(dtype)
        dtype_counts[dtype_str] = dtype_counts.get(dtype_str, 0) + 1
    for dtype, count in dtype_counts.items():
        logger.info(f"  {dtype}: {count} columns")


if __name__ == "__main__":
    print("\n" + "="*80)
    print("HorRAGor Data Aggregator - Examples")
    print("="*80)
    
    # Uncomment the example you want to run
    
    # Basic usage
    aggregator = example_basic_usage()
    
    # Custom workflow with specific sources
    # example_custom_workflow()
    
    # PySpark data only
    # example_pyspark_only()
    
    # Data exploration
    # example_data_exploration()
    
    # Export data
    # example_export_data()
    
    # Advanced filtering
    # example_advanced_filtering()
    
    # Data quality checks
    # example_data_quality_checks()
    
    print("\n" + "="*80)
    print("Examples completed!")
    print("="*80 + "\n")
