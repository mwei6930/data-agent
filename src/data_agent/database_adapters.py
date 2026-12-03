import re
from contextlib import closing
from datetime import date, datetime
from decimal import Decimal

from .common import DataAgentError

WAREHOUSE_ENGINES = {
    "oracle",
    "sqlserver",
    "snowflake",
    "databricks",
    "bigquery",
    "clickhouse",
    "hive",
}


def warehouse_sql(engine, table, columns, filters, limit, quote_identifier):
    quote = "`" if engine in ("databricks", "bigquery", "clickhouse", "hive") else '"'
    target = quote_identifier(table, quote, allow_project=engine == "bigquery")
    fields = ", ".join(quote_identifier(name, quote) for name in columns) if columns else "*"
    markers = {
        "oracle": lambda i: f":{i + 1}",
        "bigquery": lambda i: f"@p{i}",
        "sqlserver": lambda i: "?",
        "databricks": lambda i: "?",
    }
    placeholder = markers.get(engine, lambda i: "%s")
    clauses = [
        f"{quote_identifier(name, quote)} = {placeholder(i)}" for i, name in enumerate(filters)
    ]
    top = f"TOP ({limit}) " if engine == "sqlserver" else ""
    sql = f"SELECT {top}{fields} FROM {target}" + (
        " WHERE " + " AND ".join(clauses) if clauses else ""
    )
    if engine == "oracle":
        return f"SELECT * FROM ({sql}) WHERE ROWNUM <= {limit}"
    if engine != "sqlserver":
        sql += f" LIMIT {limit}"
    return sql


def dbapi_connect(engine, config):
    if engine == "oracle":
        import oracledb

        if config.get("client_lib_dir") and oracledb.is_thin_mode():
            oracledb.init_oracle_client(lib_dir=config["client_lib_dir"])
        connection = oracledb.connect(
            user=config["user"], password=config["password"], dsn=config["dsn"]
        )
        connection.call_timeout = 10000
        return connection
    if engine == "sqlserver":
        import pyodbc

        dsn = config["connection_string"].rstrip(";")
        # Keep the encryption policy in this adapter even if a DSN supplies its own defaults.
        if re.search(
            r"(?i)(?:^|;)\s*(?:encrypt|trustservercertificate|servercertificate)\s*=", dsn
        ):
            raise DataAgentError(
                "请从 SQL Server 连接串移除 Encrypt、TrustServerCertificate 和 ServerCertificate。"
            )
        connection = pyodbc.connect(
            dsn + ";Encrypt=yes;TrustServerCertificate=no", timeout=5, readonly=True
        )
        connection.timeout = 10
        return connection
    if engine == "snowflake":
        import snowflake.connector

        keys = (
            "account",
            "user",
            "password",
            "authenticator",
            "token",
            "warehouse",
            "database",
            "schema",
            "role",
            "private_key_file",
            "private_key_file_pwd",
        )
        return snowflake.connector.connect(
            **{key: config[key] for key in keys if key in config},
            login_timeout=5,
            network_timeout=15,
            session_parameters={"STATEMENT_TIMEOUT_IN_SECONDS": 10},
        )
    if engine == "databricks":
        from databricks import sql

        return sql.connect(
            server_hostname=config["server_hostname"],
            http_path=config["http_path"],
            access_token=config["access_token"],
            catalog=config.get("catalog"),
            schema=config.get("schema"),
            _socket_timeout=15,
        )

    from impala import dbapi

    return dbapi.connect(
        host=config["host"],
        port=int(config.get("port", 10000)),
        use_ssl=True,
        ca_cert=config["ca_cert"],
        database=config.get("database", "default"),
        auth_mechanism=config.get("auth_mechanism", "LDAP"),
        user=config.get("user"),
        password=config.get("password"),
        timeout=15,
    )


def bigquery_read(config, sql, values, limit):
    from google.cloud import bigquery

    types = {
        bool: "BOOL",
        int: "INT64",
        float: "FLOAT64",
        str: "STRING",
        date: "DATE",
        datetime: "TIMESTAMP",
        Decimal: "NUMERIC",
    }
    params = [
        bigquery.ScalarQueryParameter(f"p{i}", types[type(value)], value)
        for i, value in enumerate(values)
    ]
    options = bigquery.QueryJobConfig(
        use_legacy_sql=False,
        query_parameters=params,
        maximum_bytes_billed=int(config.get("maximum_bytes_billed", 100_000_000)),
    )
    with closing(bigquery.Client(project=config.get("project"))) as client:
        rows = client.query(sql, job_config=options, location=config.get("location")).result(
            timeout=15, max_results=limit
        )
        names = [field.name for field in rows.schema]
        return names, [tuple(row.values()) for row in rows]


def warehouse_read(config, table, columns, filters, limit, quote_identifier):
    engine = config["engine"]
    if engine == "snowflake" and table in config.get("semantic_views", {}):
        view = config["semantic_views"][table]
        target = quote_identifier(table, '"')
        dimensions = ", ".join(quote_identifier(name, '"') for name in view.get("dimensions", []))
        measures = ", ".join(quote_identifier(name, '"') for name in view.get("metrics", []))
        clauses = " ".join(
            part
            for part in (
                f"DIMENSIONS {dimensions}" if dimensions else "",
                f"METRICS {measures}" if measures else "",
            )
            if part
        )
        if not clauses:
            raise DataAgentError("语义视图须配置维度或指标。")
        projection = ", ".join(quote_identifier(name, '"') for name in columns) if columns else "*"
        where = " AND ".join(f"{quote_identifier(name, chr(34))} = %s" for name in filters)
        sql = f"SELECT {projection} FROM SEMANTIC_VIEW({target} {clauses})"
        sql += (f" WHERE {where}" if where else "") + f" LIMIT {limit}"
    else:
        sql = warehouse_sql(engine, table, columns, filters, limit, quote_identifier)
    values = list(filters.values())
    if engine == "bigquery":
        return bigquery_read(config, sql, values, limit)
    if engine == "clickhouse":
        import clickhouse_connect

        with closing(
            clickhouse_connect.get_client(
                host=config["host"],
                port=int(config.get("port", 8443)),
                username=config["user"],
                password=config["password"],
                database=config.get("database", "default"),
                secure=True,
                verify=True,
                ca_cert=config.get("ca_cert"),
                connect_timeout=5,
                send_receive_timeout=10,
            )
        ) as client:
            result = client.query(sql, parameters=values or None)
            return result.column_names, result.result_rows[:limit]
    with (
        closing(dbapi_connect(engine, config)) as connection,
        closing(connection.cursor()) as cursor,
    ):
        if engine == "oracle":
            cursor.execute("SET TRANSACTION READ ONLY")
        cursor.execute(sql, values) if values else cursor.execute(sql)
        names = [column[0] for column in cursor.description]
        if engine == "hive":
            # HiveServer2 can qualify unaliased output with the registered table name.
            prefixes = (f"{table}.", f"{table.rsplit('.', 1)[-1]}.")
            names = [
                next((name[len(prefix) :] for prefix in prefixes if name.startswith(prefix)), name)
                for name in names
            ]
        rows = cursor.fetchmany(limit)
        if engine == "sqlserver":
            # pyodbc.Row is not recognized as a row sequence by pandas.
            rows = [tuple(row) for row in rows]
        if engine == "oracle":
            rows = [
                tuple(value.read(1, 4097) if hasattr(value, "read") else value for value in row)
                for row in rows
            ]
        return names, rows


def oracle_read_procedure(config, alias, limit):
    declaration = config["procedures"][alias]
    procedure = declaration["name"]
    if declaration.get("read_only") is not True or not re.fullmatch(
        r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*){0,2}", procedure
    ):
        raise DataAgentError("只允许登记的只读 REF CURSOR 过程。")
    arguments = declaration.get("arguments", [])
    if (
        not isinstance(arguments, list)
        or len(arguments) > 20
        or any(type(arg) not in (str, int, float, bool, type(None)) for arg in arguments)
    ):
        raise DataAgentError("Oracle 过程仅支持配置中的固定标量参数。")
    with closing(dbapi_connect("oracle", config)) as connection:
        with closing(connection.cursor()) as caller, closing(connection.cursor()) as output:
            caller.execute("SET TRANSACTION READ ONLY")
            caller.callproc(procedure, [*arguments, output])
            return [column[0] for column in output.description], output.fetchmany(limit)
