import polars as pl 

df = pl.read_csv('data/local_csv/horror_movies.csv')

print(df)