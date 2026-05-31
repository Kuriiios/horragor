"""
HorRAGor Data Aggregator
Aggregates data from multiple sources into a unified Polars dataframe.

Data Source Priority (descending):
1. TMDB (Source Maîtresse) - Master IDs and titles
2. Rotten Tomatoes (Enrichissement 1) - Scores and reviews
3. Kaggle/Local CSV (Enrichissement 2) - Literary details and synopsis
4. IMDB (Enrichissement 3) - Casting and trivia
5. Spark Data (Enrichissement 4) - Heavy textual analysis
"""

import polars as pl
from pathlib import Path
from typing import Dict, Optional, List
import logging
from datetime import datetime
import os
import sys

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


# ============================================================================
# DATA LOADERS - Source-specific functions
# ============================================================================

class DataLoader:
    """Base class for data loaders"""
    
    @staticmethod
    def load_api_data(api_source: str = "tmdb") -> Optional[pl.DataFrame]:
        """
        Load data from API sources (TMDB, etc.)
        
        Args:
            api_source: API source name ('tmdb', 'rotten_tomatoes', etc.)
            
        Returns:
            Polars DataFrame or None if not implemented
        """
        logger.info(f"Loading {api_source} API data...")
        try:
            # TODO: Implement API data loading
            # This should call the appropriate API functions from data/api/api.py
            logger.warning(f"{api_source} API loading not yet implemented")
            return None
        except Exception as e:
            logger.error(f"Error loading {api_source} API data: {e}")
            return None
    
    @staticmethod
    def load_database_data(db_path: str = "data/db/movie.sqlite") -> Optional[pl.DataFrame]:
        """
        Load data from SQLite database (IMDB data)
        
        Args:
            db_path: Path to SQLite database
            
        Returns:
            Polars DataFrame or None
        """
        logger.info("Loading database data (IMDB)...")
        try:
            import sqlite3
            
            if not Path(db_path).exists():
                logger.warning(f"Database not found: {db_path}")
                return None
            
            conn = sqlite3.connect(db_path)
            
            # Query IMDB data with filtering for horror genre
            query = """
                SELECT 
                    tb.tconst as imdb_id,
                    tb.primaryTitle as title,
                    tb.startYear as year,
                    tb.runtimeMinutes as runtime,
                    tb.genres,
                    tr.averageRating as imdb_score,
                    tr.numVotes as imdb_votes
                FROM title_basics tb
                LEFT JOIN title_ratings tr ON tb.tconst = tr.tconst
                WHERE tb.genres LIKE '%Horror%'
                AND tr.numVotes >= 1000
            """
            
            df = pl.read_database(query, connection=conn)
            conn.close()
            logger.info(f"Loaded {len(df)} records from database")
            return df
            
        except Exception as e:
            logger.error(f"Error loading database data: {e}")
            return None
    
    @staticmethod
    def load_local_csv(csv_path: str = "data/local_csv/horror_movies.csv") -> Optional[pl.DataFrame]:
        """
        Load data from local CSV files (Kaggle data)
        
        Args:
            csv_path: Path to CSV file
            
        Returns:
            Polars DataFrame or None
        """
        logger.info(f"Loading local CSV data from {csv_path}...")
        try:
            if not Path(csv_path).exists():
                logger.warning(f"CSV file not found: {csv_path}")
                return None
            
            df = pl.read_csv(csv_path)
            logger.info(f"Loaded {len(df)} records from {Path(csv_path).name}")
            return df
            
        except Exception as e:
            logger.error(f"Error loading local CSV: {e}")
            return None
    
    @staticmethod
    def load_pyspark_data(data_folder: str = "data/big_data/datas") -> Optional[Dict[str, pl.DataFrame]]:
        """
        Load data from PySpark (Kaggle CSV files)
        
        Args:
            data_folder: Path to folder containing CSV files
            
        Returns:
            Dictionary of Polars DataFrames or None
        """
        logger.info(f"Loading PySpark data from {data_folder}...")
        try:
            data_folder_path = Path(data_folder)
            
            if not data_folder_path.exists():
                logger.warning(f"Data folder not found: {data_folder}")
                return None
            
            dataframes = {}
            csv_files = list(data_folder_path.glob("*.csv"))
            
            if not csv_files:
                logger.warning(f"No CSV files found in {data_folder}")
                return None
            
            for csv_file in sorted(csv_files):
                filename = csv_file.stem
                try:
                    df = pl.read_csv(str(csv_file))
                    dataframes[filename] = df
                    logger.info(f"  ✓ Loaded {filename}: {len(df)} rows, {len(df.columns)} columns")
                except Exception as e:
                    logger.error(f"  ✗ Error loading {filename}: {e}")
            
            logger.info(f"Total PySpark datasets loaded: {len(dataframes)}")
            return dataframes if dataframes else None
            
        except Exception as e:
            logger.error(f"Error loading PySpark data: {e}")
            return None
    
    @staticmethod
    def load_web_scraping_data() -> Optional[pl.DataFrame]:
        """
        Load data from web scraping (Rotten Tomatoes)
        
        Returns:
            Polars DataFrame or None if not implemented
        """
        logger.info("Loading web scraping data (Rotten Tomatoes)...")
        try:
            # TODO: Implement web scraping data loading
            # This should call the scraper from data/web_scrapping/web_scrapping.py
            logger.warning("Web scraping data loading not yet implemented")
            return None
        except Exception as e:
            logger.error(f"Error loading web scraping data: {e}")
            return None


# ============================================================================
# NORMALIZERS - Data standardization functions
# ============================================================================

class DataNormalizer:
    """Handles data normalization and standardization"""
    
    @staticmethod
    def normalize_date(date_value) -> Optional[str]:
        """
        Normalize dates to ISO 8601 format (YYYY-MM-DD)
        
        Args:
            date_value: Date in various formats
            
        Returns:
            ISO 8601 formatted date or None
        """
        if not date_value:
            return None
        
        try:
            # If it's a year only (integer)
            if isinstance(date_value, (int, float)):
                return f"{int(date_value)}-01-01"
            
            # If it's already ISO format
            if isinstance(date_value, str):
                if len(date_value) == 4:  # Year only
                    return f"{date_value}-01-01"
                # Assume it's already in ISO format or parse it
                return date_value
            
            return None
        except Exception as e:
            logger.debug(f"Error normalizing date {date_value}: {e}")
            return None
    
    @staticmethod
    def normalize_score(score_value, source_scale: int = 10) -> Optional[float]:
        """
        Normalize scores to 0-10 scale
        
        Args:
            score_value: Score value
            source_scale: Original scale (10 or 100)
            
        Returns:
            Normalized score (0-10) or None
        """
        if not score_value:
            return None
        
        try:
            score = float(score_value)
            
            if source_scale == 100:  # Rotten Tomatoes scale
                return round(score / 10, 2)
            
            return round(score, 2)
        except (ValueError, TypeError):
            return None
    
    @staticmethod
    def normalize_text(text_value: str) -> Optional[str]:
        """
        Normalize text: trim whitespace, remove HTML, convert to UTF-8
        
        Args:
            text_value: Raw text
            
        Returns:
            Normalized text or None
        """
        if not text_value:
            return None
        
        try:
            import re
            import html
            
            # Convert to string if needed
            text = str(text_value)
            
            # Decode HTML entities
            text = html.unescape(text)
            
            # Remove HTML tags
            text = re.sub(r'<[^>]+>', '', text)
            
            # Normalize whitespace
            text = ' '.join(text.split())
            
            # Encode/decode to UTF-8
            text = text.encode('utf-8', errors='ignore').decode('utf-8')
            
            return text if text else None
        except Exception as e:
            logger.debug(f"Error normalizing text: {e}")
            return None
    
    @staticmethod
    def standardize_column_names(df: pl.DataFrame) -> pl.DataFrame:
        """
        Standardize column names (lowercase, replace spaces with underscores)
        
        Args:
            df: Polars DataFrame
            
        Returns:
            DataFrame with standardized column names
        """
        new_columns = {col: col.lower().replace(' ', '_') for col in df.columns}
        return df.rename(new_columns)


# ============================================================================
# AGGREGATOR - Main aggregation logic
# ============================================================================

class DataAggregator:
    """Main class for aggregating data from multiple sources"""
    
    def __init__(self):
        self.loader = DataLoader()
        self.normalizer = DataNormalizer()
        self.data_sources: Dict[str, pl.DataFrame] = {}
        self.aggregated_df: Optional[pl.DataFrame] = None
    
    def load_all_sources(self) -> None:
        """Load data from all available sources"""
        logger.info("="*60)
        logger.info("LOADING DATA FROM ALL SOURCES")
        logger.info("="*60)
        
        # Load each source
        sources = {
            'local_csv': self.loader.load_local_csv(),
            'database': self.loader.load_database_data(),
            'api': self.loader.load_api_data(),
            'web_scraping': self.loader.load_web_scraping_data(),
        }
        
        # Load PySpark data (returns dictionary)
        pyspark_data = self.loader.load_pyspark_data()
        if pyspark_data:
            sources['pyspark'] = pyspark_data
        
        # Store loaded sources
        for source_name, data in sources.items():
            if data is not None:
                if isinstance(data, dict):
                    self.data_sources[source_name] = data
                else:
                    self.data_sources[source_name] = data
                    logger.info(f"✓ {source_name.upper()} data loaded successfully")
            else:
                logger.warning(f"✗ {source_name.upper()} data not available")
    
    def preprocess_source(self, df: pl.DataFrame, source_name: str) -> pl.DataFrame:
        """
        Preprocess data from a specific source
        
        Args:
            df: DataFrame to preprocess
            source_name: Name of the source
            
        Returns:
            Preprocessed DataFrame
        """
        logger.info(f"Preprocessing {source_name} data...")
        
        # Standardize column names
        df = self.normalizer.standardize_column_names(df)
        
        # Source-specific preprocessing
        if source_name == 'database':
            # Normalize year to full date
            if 'year' in df.columns:
                df = df.with_columns(
                    pl.col('year').map_elements(
                        lambda x: self.normalizer.normalize_date(x),
                        return_dtype=pl.Utf8
                    ).alias('release_date')
                )
            # Normalize IMDB score
            if 'imdb_score' in df.columns:
                df = df.with_columns(
                    pl.col('imdb_score').map_elements(
                        lambda x: self.normalizer.normalize_score(x, 10),
                        return_dtype=pl.Float64
                    )
                )
        
        elif source_name == 'local_csv':
            # Normalize any date columns
            for col in df.columns:
                if 'date' in col.lower() or 'year' in col.lower():
                    df = df.with_columns(
                        pl.col(col).map_elements(
                            lambda x: self.normalizer.normalize_date(x),
                            return_dtype=pl.Utf8
                        )
                    )
        
        elif source_name == 'web_scraping':
            # Normalize Rotten Tomatoes scores (100 scale to 10)
            for col in df.columns:
                if 'score' in col.lower() or 'rating' in col.lower():
                    df = df.with_columns(
                        pl.col(col).map_elements(
                            lambda x: self.normalizer.normalize_score(x, 100),
                            return_dtype=pl.Float64
                        )
                    )
        
        return df
    
    def aggregate(self) -> pl.DataFrame:
        """
        Aggregate all data sources into a single DataFrame
        
        Returns:
            Aggregated Polars DataFrame
        """
        logger.info("="*60)
        logger.info("AGGREGATING DATA SOURCES")
        logger.info("="*60)
        
        if not self.data_sources:
            logger.error("No data sources loaded. Call load_all_sources() first.")
            return pl.DataFrame()
        
        # Start with the primary source (local_csv or database as master)
        master_df = None
        
        # Priority: local_csv as master source
        if 'local_csv' in self.data_sources:
            master_df = self.preprocess_source(self.data_sources['local_csv'], 'local_csv')
            logger.info("Using local_csv as master source")
        
        # If no local_csv, use database as master
        elif 'database' in self.data_sources:
            master_df = self.preprocess_source(self.data_sources['database'], 'database')
            logger.info("Using database as master source")
        
        if master_df is None:
            logger.warning("No master data source available")
            return pl.DataFrame()
        
        # Enrich with other sources
        if 'database' in self.data_sources and master_df is not self.data_sources['database']:
            db_df = self.preprocess_source(self.data_sources['database'], 'database')
            # Join on movie title/IMDB ID
            master_df = self._merge_sources(master_df, db_df, 'database')
        
        if 'web_scraping' in self.data_sources:
            web_df = self.preprocess_source(self.data_sources['web_scraping'], 'web_scraping')
            master_df = self._merge_sources(master_df, web_df, 'web_scraping')
        
        # Handle PySpark data (may be multiple dataframes)
        if 'pyspark' in self.data_sources:
            pyspark_dict = self.data_sources['pyspark']
            for name, spark_df in pyspark_dict.items():
                processed_df = self.preprocess_source(spark_df, f'pyspark/{name}')
                master_df = self._merge_sources(master_df, processed_df, f'pyspark/{name}')
        
        self.aggregated_df = master_df
        logger.info(f"Aggregation complete: {len(master_df)} records, {len(master_df.columns)} columns")
        
        return master_df
    
    def _merge_sources(self, left: pl.DataFrame, right: pl.DataFrame, source_name: str) -> pl.DataFrame:
        """
        Merge two DataFrames with fuzzy matching
        
        Args:
            left: Left DataFrame
            right: Right DataFrame
            source_name: Name of right source (for logging)
            
        Returns:
            Merged DataFrame
        """
        logger.info(f"Merging {source_name}...")
        
        # Simple join logic - can be extended with fuzzy matching
        # Try to join on common columns
        common_cols = set(left.columns) & set(right.columns)
        
        if common_cols:
            # Remove id-like columns from join to avoid conflicts
            join_cols = [col for col in common_cols if not col.endswith('_id')]
            if join_cols:
                try:
                    merged = left.join(right, on=join_cols, how='left')
                    logger.info(f"  ✓ Merged on columns: {join_cols}")
                    return merged
                except Exception as e:
                    logger.warning(f"  ! Join failed: {e}, concatenating instead")
        
        # If no common columns, concatenate vertically
        try:
            merged = pl.concat([left, right], how='diagonal')
            logger.info("  ✓ Concatenated (no common columns)")
            return merged
        except Exception as e:
            logger.error(f"  ✗ Failed to merge: {e}")
            return left
    
    def remove_duplicates(self) -> pl.DataFrame:
        """
        Remove duplicate records based on title + release_date
        
        Returns:
            DataFrame with duplicates removed
        """
        if self.aggregated_df is None:
            logger.warning("No aggregated data to deduplicate")
            return pl.DataFrame()
        
        logger.info("Removing duplicates...")
        
        # Try to remove duplicates on title + date columns
        duplicate_cols = []
        if 'title' in self.aggregated_df.columns:
            duplicate_cols.append('title')
        if 'release_date' in self.aggregated_df.columns:
            duplicate_cols.append('release_date')
        
        if duplicate_cols:
            df_dedup = self.aggregated_df.unique(subset=duplicate_cols, keep='first')
            logger.info(f"Removed {len(self.aggregated_df) - len(df_dedup)} duplicates")
            self.aggregated_df = df_dedup
        
        return self.aggregated_df
    
    def get_aggregated_dataframe(self) -> pl.DataFrame:
        """Get the final aggregated DataFrame"""
        return self.aggregated_df or pl.DataFrame()
    
    def to_csv(self, output_path: str = "aggregated_movies.csv") -> None:
        """Export aggregated data to CSV"""
        if self.aggregated_df is None:
            logger.error("No aggregated data to export")
            return
        
        self.aggregated_df.write_csv(output_path)
        logger.info(f"Exported aggregated data to {output_path}")
    
    def to_parquet(self, output_path: str = "aggregated_movies.parquet") -> None:
        """Export aggregated data to Parquet"""
        if self.aggregated_df is None:
            logger.error("No aggregated data to export")
            return
        
        self.aggregated_df.write_parquet(output_path)
        logger.info(f"Exported aggregated data to {output_path}")
    
    def summary(self) -> None:
        """Print summary of aggregated data"""
        if self.aggregated_df is None:
            logger.error("No aggregated data available")
            return
        
        print("\n" + "="*60)
        print("AGGREGATION SUMMARY")
        print("="*60)
        print(f"Total Records: {len(self.aggregated_df)}")
        print(f"Total Columns: {len(self.aggregated_df.columns)}")
        print(f"\nColumns: {', '.join(self.aggregated_df.columns)}")
        print(f"\nData Shape: {self.aggregated_df.shape}")
        print(f"\nFirst few records:")
        print(self.aggregated_df.head(5))
        print("="*60 + "\n")


# ============================================================================
# MAIN EXECUTION
# ============================================================================

def main():
    """Main execution function"""
    logger.info("Starting HorRAGor Data Aggregation Pipeline...")
    
    # Initialize aggregator
    aggregator = DataAggregator()
    
    # Load all data sources
    aggregator.load_all_sources()
    
    # Aggregate data
    aggregated_df = aggregator.aggregate()
    
    # Remove duplicates
    aggregator.remove_duplicates()
    
    # Print summary
    aggregator.summary()
    
    # Export results
    aggregator.to_csv("aggregated_movies.csv")
    aggregator.to_parquet("aggregated_movies.parquet")
    
    return aggregator.get_aggregated_dataframe()


if __name__ == "__main__":
    main()
