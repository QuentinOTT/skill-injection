import os

import oracledb


def get_db_config(user_var="DB_USER", password_var="DB_PASSWORD", dsn_var="DB_DSN"):
    missing = [v for v in (user_var, password_var, dsn_var) if not os.environ.get(v)]
    if missing:
        raise ValueError(f"Variables Oracle manquantes : {', '.join(missing)}")
    return {
        "user": os.environ[user_var],
        "password": os.environ[password_var],
        "dsn": os.environ[dsn_var],
    }


def connect(user_var="DB_USER", password_var="DB_PASSWORD", dsn_var="DB_DSN"):
    return oracledb.connect(
        **get_db_config(user_var=user_var, password_var=password_var, dsn_var=dsn_var)
    )


get_connection = connect


def get_checkpoint(conn, connector):
    sql = "SELECT cursor_value FROM checkpoints WHERE connector = :1"
    with conn.cursor() as cur:
        cur.execute(sql, [connector])
        row = cur.fetchone()
    if not row or not row[0]:
        return None
    return str(row[0])


def save_checkpoint(conn, connector, cursor_value):
    sql = (
        "MERGE INTO checkpoints c "
        "USING (SELECT :1 AS connector, :2 AS cursor_value FROM dual) s "
        "ON (c.connector = s.connector) "
        "WHEN MATCHED THEN "
        "  UPDATE SET c.cursor_value = s.cursor_value, c.updated_at = SYSTIMESTAMP "
        "WHEN NOT MATCHED THEN "
        "  INSERT (connector, cursor_value, updated_at) "
        "  VALUES (s.connector, s.cursor_value, SYSTIMESTAMP)"
    )
    with conn.cursor() as cur:
        cur.execute(sql, [connector, cursor_value])
    conn.commit()


def reset_checkpoint(conn, connector, start_url):
    save_checkpoint(conn, connector, start_url)
