"""PostgreSQL connection settings shared by the experiment scripts.

No password is stored here or anywhere else in the code. libpq picks it up
from the PGPASSWORD environment variable or from ~/.pgpass.

Override any setting through the environment:

    PLI_NYC_TAXI_DB   database with the NYC taxi tables   (default: nyc-taxi-data)
    PLI_BIGDATA_DB    database with the HEP tables        (default: BigDataTest)
    PLI_DB_USER       database user     (default: unset, so libpq uses PGUSER
                                         or the current OS user)
    PLI_DB_HOST       database host     (default: localhost; set it to an empty
                                         string to use the local Unix socket)
"""
import os

NYC_TAXI_DB = os.environ.get("PLI_NYC_TAXI_DB", "nyc-taxi-data")
BIGDATA_DB = os.environ.get("PLI_BIGDATA_DB", "BigDataTest")

DB_USER = os.environ.get("PLI_DB_USER")
DB_HOST = os.environ.get("PLI_DB_HOST", "localhost")


def dsn(dbname=NYC_TAXI_DB):
    """Return the libpq connection string for dbname."""
    parts = ["dbname='%s'" % dbname]
    if DB_USER:
        parts.append("user='%s'" % DB_USER)
    if DB_HOST:
        parts.append("host='%s'" % DB_HOST)
    return " ".join(parts)
