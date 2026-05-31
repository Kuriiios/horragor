import sqlite3

conn = sqlite3.connect('movie.sqlite')  # Creates a new database file if it doesn’t exist
cursor = conn.cursor()

cursor.execute('SELECT * FROM movies')
rows = cursor.fetchall()
conn.close()
for row in rows:
   print(row)