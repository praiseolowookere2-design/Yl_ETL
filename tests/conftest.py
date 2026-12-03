import os
import pytest
import psycopg2
from unittest import mock
from airflow.models import Variable, Connection, DagBag


@pytest.fixture
def api_key():
    with mock.patch.dict('os.environ', AIRFLOW_VAR_API_KEY='fake_key1234'):
        yield Variable.get('API_KEY')


@pytest.fixture
def channel_name():
    with mock.patch.dict('os.environ', AIRFLOW_VAR_CHANNEL_NAME='fake_name05'):
        yield Variable.get('CHANNEL_NAME')

@pytest.fixture
def mock_postgres_conn_var():
    conn = Connection(
        login='fake_login',
        password='mock_password',
        host='mock_host',
        port=1234,
        schema='mock_db_name'
    )       
    conn_uri=conn.get_uri()
    with mock.patch.dict('os.environ',AIRFLOW_CONN_POSTGRES_DB_YT_ELT= conn_uri):
        yield Connection.get_connection_from_secrets(conn_id='postgres_db_yt_elt')

    
@pytest.fixture
def dag_bag():
    yield DagBag(include_examples=False)



@pytest.fixture
def airflow_variable():
    def get_var(variable_name):
        # "api_key" -> "AIRFLOW_VAR_API_KEY"
        env_var = f'AIRFLOW_VAR_{variable_name.upper()}'
        value = os.getenv(env_var)
        if value is None:
            pytest.fail(f'{env_var} is not set')
        return value

    return get_var


@pytest.fixture
def real_postgres_connection():
    settings = {
        'dbname': os.getenv('ELT_DATABASE_NAME'),
        'user': os.getenv('ELT_DATABASE_USERNAME'),
        'password': os.getenv('ELT_DATABASE_PASSWORD'),
        'host': os.getenv('POSTGRES_CONN_HOST'),
        'port': os.getenv('POSTGRES_CONN_PORT'),
    }
    missing = [name for name, value in settings.items() if not value]
    if missing:
        pytest.fail(f'Missing settings: {missing}')

    conn = None
    try:
        conn = psycopg2.connect(**settings)
        yield conn
    except psycopg2.Error as e:
        pytest.fail(f'Failed to connect to the database: {e}')
    finally:
        if conn:
            conn.close()