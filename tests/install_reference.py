"""Verify installation, preload readiness, permissions and removal."""

import os

from helpers import connect, expect_error, query


def main():
    connection = connect()
    try:
        assert int(query(connection, "SHOW server_version_num")[0][0]) // 10000 == 17
        query(connection, "CREATE EXTENSION documentdb CASCADE")
        query(connection, "CREATE EXTENSION documentdb_changefeed")
        assert query(connection, "SELECT documentdb_changefeed.version()")[0][0] == "0.2.0-dev"
        if os.environ.get("CHANGEFEED_LOGICAL_TEST") != "1":
            query(connection, "SET documentdb_changefeed.enable=on")
            expect_error("55000", lambda: query(
                connection, "SELECT * FROM documentdb_api_internal.change_stream_aggregation"
                " ('unconfigured','events','{}','{}')",
            ))
            query(connection, "RESET documentdb_changefeed.enable")
        query(connection, "SELECT documentdb_api.insert_one"
              " ('cf_install','events','{\"_id\":\"retained\"}')")
        query(connection, "CREATE ROLE cf_install_reader")
        query(connection, "SET ROLE cf_install_reader")
        try:
            expect_error("42501", lambda: query(connection, "SELECT documentdb_changefeed.version()"))
        finally:
            query(connection, "RESET ROLE")
        query(connection, "DROP ROLE cf_install_reader")
        query(connection, "DROP EXTENSION documentdb_changefeed")
        assert query(connection, "SELECT count(*) FROM documentdb_api.collection"
                     " ('cf_install','events')")[0][0] == 1
        print("PASS installation: extension version, preload readiness, permissions and removal")
    finally:
        connection.close()


if __name__ == "__main__":
    main()
