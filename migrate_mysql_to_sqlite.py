"""Standalone utility to safely copy unsent rows from legacy local MySQL to SQLite."""

import argparse
import getpass
import sys

from config_loader import ConfigError, load_config
from database import DEFAULT_SQLITE_PATH, migrate_from_local_mysql


def main() -> int:
    """Run safe migration from local MySQL (local_lightbridge_air_quality) to SQLite."""
    parser = argparse.ArgumentParser(
        description="Safely copy unsent rows from old local MySQL DB to local SQLite."
    )
    parser.add_argument("--host", default=None, help="Local MySQL host (default: config or localhost)")
    parser.add_argument("--user", default=None, help="Local MySQL user (default: config or root)")
    parser.add_argument("--password", default=None, help="Local MySQL password")
    parser.add_argument(
        "--database", default=None, help="Local MySQL database (default: config or lightbridge_db)"
    )
    parser.add_argument("--sqlite-path", default=DEFAULT_SQLITE_PATH, help="Target SQLite DB path")
    args = parser.parse_args()

    cfg_mysql = {}
    try:
        cfg = load_config()
        cfg_mysql = cfg.get("local_mysql_migration", {})
    except ConfigError:
        pass

    host = args.host or cfg_mysql.get("host", "localhost")
    user = args.user or cfg_mysql.get("user", "root")
    database = args.database or cfg_mysql.get("database", "lightbridge_db")
    password = args.password if args.password is not None else cfg_mysql.get("password")
    if password is None:
        password = getpass.getpass(f"Password for MySQL user '{user}@{host}': ")

    mysql_params = {
        "host": host,
        "user": user,
        "password": password,
        "database": database,
        "connection_timeout": 10,
    }

    migrated, skipped = migrate_from_local_mysql(mysql_params, sqlite_path=args.sqlite_path)
    print(f"Migration finished: {migrated} row(s) copied to SQLite, {skipped} already present.")
    print("Note: Legacy MySQL rows were NOT deleted. Verify SQLite/cloud sync before archiving.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
