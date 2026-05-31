"""
PySpark data loader for horror movies dataset
Loads all CSV files from the datas folder and makes them available for aggregation
"""

from pyspark.sql import SparkSession
from pathlib import Path
from typing import Dict
import os


def initialize_spark() -> SparkSession:
    """
    Initialize and return a Spark session.
    
    Returns:
        SparkSession: Configured Spark session
    """
    spark = SparkSession.builder \
        .appName("HorrorMoviesAnalysis") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()
    
    return spark


def load_data_from_folder(spark: SparkSession, data_folder: str) -> Dict:
    """
    Load all CSV files from a specified folder into Spark DataFrames.
    
    Args:
        spark (SparkSession): Active Spark session
        data_folder (str): Path to the folder containing CSV files
        
    Returns:
        Dict: Dictionary containing DataFrames with filenames (without .csv) as keys
    """
    dataframes = {}
    
    # Get all CSV files in the folder
    csv_files = Path(data_folder).glob("*.csv")
    
    for csv_file in sorted(csv_files):
        filename = csv_file.stem  # Get filename without extension
        filepath = str(csv_file)
        
        try:
            # Load CSV with automatic schema inference
            df = spark.read \
                .option("header", "true") \
                .option("inferSchema", "true") \
                .option("multiLine", "true") \
                .option("escape", "\"") \
                .csv(filepath)
            
            dataframes[filename] = df
            print(f"✓ Loaded {filename}: {df.count()} rows, {len(df.columns)} columns")
            
        except Exception as e:
            print(f"✗ Error loading {filename}: {str(e)}")
    
    return dataframes


def main():
    """
    Main function: Initialize Spark and load all data.
    """
    # Initialize Spark session
    spark = initialize_spark()
    print("Spark session initialized\n")
    
    # Get the data folder path (relative to this script)
    script_dir = Path(__file__).parent
    data_folder = script_dir / "datas"
    
    print(f"Loading data from: {data_folder}\n")
    
    # Load all CSV files
    dataframes = load_data_from_folder(spark, str(data_folder))
    
    print(f"\nTotal datasets loaded: {len(dataframes)}")
    print("\nAvailable DataFrames:")
    for name, df in dataframes.items():
        print(f"  - {name}: {df.count()} rows")
    
    # Display sample data from each DataFrame
    print("\n" + "="*60)
    print("Data Preview")
    print("="*60)
    
    for name, df in dataframes.items():
        print(f"\n{name.upper()}:")
        df.show(3, truncate=True)
    
    return spark, dataframes


if __name__ == "__main__":
    spark, dataframes = main()
    
    # Keep Spark session active for further operations
    print("\n✓ Data loaded and ready for aggregation!")
    print("Variables available:")
    print("  - spark: SparkSession")
    print("  - dataframes: Dict of DataFrames")
    print("\nExample usage:")
    print("  movies_df = dataframes['movies_metadata']")
    print("  ratings_df = dataframes['ratings']")
    print("  credits_df = dataframes['credits']")
