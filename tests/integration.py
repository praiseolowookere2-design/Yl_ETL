import psycopg2
import pytest
import requests


def test_youtube_api_response(airflow_variable):
    api_key = airflow_variable('api_key')
    channel_handle = airflow_variable('channel_handle')

    url = (
        'https://youtube.googleapis.com/youtube/v3/channels'
        f'?part=contentDetails&forHandle={channel_handle}&key={api_key}'
    )

    try:
        response = requests.get(url, timeout=30)
    except requests.RequestException as e:
        pytest.fail(f'Request failed: {str(e).replace(api_key, "***")}')

    assert response.status_code == 200

    data = response.json()
    assert 'items' in data
    assert data['items'][0]['contentDetails']['relatedPlaylists']['uploads'].startswith('UU')

def test_real_postgres_connection(real_postgres_connection):
    with real_postgres_connection.cursor() as cursor:
        cursor.execute('SELECT 1;')
        assert cursor.fetchone()[0] == 1