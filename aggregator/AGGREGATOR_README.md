# HorRAGor Data Aggregator Guide

## Overview

The `aggregator.py` script provides a modular, extensible pipeline for aggregating horror movie data from multiple sources into a unified Polars dataframe.

## Architecture

### Class Structure

```
DataLoader
├── load_api_data()           # TMDB, etc.
├── load_database_data()      # SQLite IMDB data
├── load_local_csv()          # Kaggle CSV files
├── load_pyspark_data()       # Spark datasets
└── load_web_scraping_data()  # Rotten Tomatoes

DataNormalizer
├── normalize_date()          # ISO 8601 conversion
├── normalize_score()         # 0-10 scale normalization
├── normalize_text()          # Text cleanup
└── standardize_column_names()

DataAggregator
├── load_all_sources()        # Orchestrate all loaders
├── aggregate()               # Merge all data
├── remove_duplicates()       # Deduplication
└── Export methods (CSV, Parquet)
```

## Quick Start

```python
from aggregator import DataAggregator

# Initialize and run
aggregator = DataAggregator()
aggregator.load_all_sources()
df = aggregator.aggregate()
aggregator.remove_duplicates()
aggregator.summary()

# Export
aggregator.to_csv("output.csv")
aggregator.to_parquet("output.parquet")

# Access final dataframe
final_df = aggregator.get_aggregated_dataframe()
```

## Data Sources Priority

According to the specification, data sources are merged in this priority order:

1. **TMDB (Source Maîtresse)** - Master IDs and official titles
2. **Rotten Tomatoes** - Scores and reviews
3. **Kaggle/Local CSV** - Literary details and synopsis
4. **IMDB** - Casting and trivia
5. **Spark Data** - Heavy textual analysis

The current implementation starts with `local_csv` as master, but can be adjusted to prioritize TMDB when implemented.

## How to Extend

### Adding a New Data Source

1. **Add a loader method** in `DataLoader` class:

```python
@staticmethod
def load_new_source(source_path: str) -> Optional[pl.DataFrame]:
    """
    Load data from new source
    """
    logger.info("Loading new source...")
    try:
        # Your loading logic here
        df = pl.read_csv(source_path)  # or your custom loader
        logger.info(f"Loaded {len(df)} records")
        return df
    except Exception as e:
        logger.error(f"Error loading: {e}")
        return None
```

2. **Call it in `load_all_sources()`**:

```python
def load_all_sources(self) -> None:
    # ... existing code ...
    sources = {
        'new_source': self.loader.load_new_source(path),
        # ... other sources ...
    }
```

3. **Add preprocessing** in `preprocess_source()`:

```python
elif source_name == 'new_source':
    # Your preprocessing logic
    if 'score' in df.columns:
        df = df.with_columns(
            pl.col('score').map_elements(
                lambda x: self.normalizer.normalize_score(x, 100),
                return_dtype=pl.Float64
            )
        )
```

4. **Define merge strategy** in `aggregate()`:

```python
if 'new_source' in self.data_sources:
    new_df = self.preprocess_source(self.data_sources['new_source'], 'new_source')
    master_df = self._merge_sources(master_df, new_df, 'new_source')
```

### Implementing a TODO Function

The script has TODO placeholders for unimplemented sources:

**API Data (TMDB)**:
```python
# In load_api_data(), replace the TODO with:
from data.api.api import fetch_tmdb_data  # Import from your API module
df = fetch_tmdb_data()  # Should return Polars DataFrame
return df
```

**Web Scraping (Rotten Tomatoes)**:
```python
# In load_web_scraping_data(), replace the TODO with:
from data.web_scrapping.web_scrapping import scrape_rotten_tomatoes
df = scrape_rotten_tomatoes()  # Should return Polars DataFrame
return df
```

### Custom Fuzzy Matching

To implement fuzzy matching for the reconciliation logic (Niveau 3 in specs):

```python
def _merge_sources_fuzzy(self, left: pl.DataFrame, right: pl.DataFrame) -> pl.DataFrame:
    """Merge with fuzzy matching on title + year"""
    from fuzzywuzzy import fuzz
    
    # Your fuzzy matching logic here
    # Match rows where title similarity > threshold
    return merged_df
```

## Normalization Rules

The script follows these normalization rules from the specification:

### Dates
- TMDB: YYYY-MM-DD (kept as-is)
- Kaggle: YYYY-MM-DD or YYYY (add -01-01)
- IMDB: startYear integer (convert to YYYY-01-01)

### Scores
- TMDB/IMDB: 0-10 scale (kept as-is)
- Rotten Tomatoes: 0-100 percentage (converted to 0-10 if needed)

### Text
- Remove HTML tags and entities
- Normalize whitespace
- Convert to UTF-8

## Performance Notes

- **PySpark data**: Automatically converted to Polars for consistency
- **Large datasets**: Consider using `read_csv_streaming()` for very large files
- **Memory**: Polars is designed for efficient in-memory operations
- **Deduplication**: Uses title + release_date as primary keys

## Output Formats

- **CSV**: `to_csv(path)` - Human-readable, good for inspection
- **Parquet**: `to_parquet(path)` - Compressed, preserves data types, recommended for production
- **DataFrame**: `get_aggregated_dataframe()` - In-memory for further processing

## Logging

The script uses Python's `logging` module. Adjust logging level in main:

```python
logging.basicConfig(level=logging.DEBUG)  # More verbose
```

## TODO Items

- [ ] Implement TMDB API data loading
- [ ] Implement Rotten Tomatoes web scraping
- [ ] Add fuzzy matching for title reconciliation
- [ ] Implement Levenshtein distance for matching
- [ ] Add data quality validation
- [ ] Create data profiling report
