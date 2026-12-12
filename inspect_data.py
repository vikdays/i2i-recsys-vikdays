import duckdb

connect = duckdb.connect()

connect.sql("""
    DESCRIBE 
    SELECT * FROM read_parquet('public_dataset/history.parquet')
""").show()

connect.sql("""
    SELECT * FROM read_parquet('public_dataset/history.parquet')
    LIMIT 5
""").show()