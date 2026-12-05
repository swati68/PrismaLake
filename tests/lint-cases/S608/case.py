def count_rows(cursor, table):
    return cursor.execute(f"SELECT count(*) FROM {table}")
