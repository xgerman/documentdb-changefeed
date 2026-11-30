import psycopg2


def connect():
    connection = psycopg2.connect(dbname="postgres", user="postgres")
    connection.autocommit = True
    return connection


def query(connection, sql, parameters=None):
    with connection.cursor() as cursor:
        cursor.execute(sql, parameters)
        return cursor.fetchall() if cursor.description else None


def expect_error(code, function):
    try:
        function()
    except psycopg2.Error as error:
        assert error.pgcode == code, (code, error.pgcode, str(error))
    else:
        raise AssertionError("Expected SQLSTATE " + code)
