def test_api_key(api_key):
  assert api_key== "fake_key1234"


def test_channel_name(channel_name):
  assert channel_name == "fake_name05"

def test_postgres_connection(mock_postgres_conn_var):
    conn=mock_postgres_conn_var
    assert conn.login=='fake_login'
    assert conn.password=='mock_password'
    assert conn.host=='mock_host'
    assert conn.port==1234
    assert conn.schema=='mock_db_name'

def test_dag_integrity(dag_bag):
    # 1. no import errors
    print('=' * 20)
    print(f'Import errors: {dag_bag.import_errors}')
    assert dag_bag.import_errors == {}, f'Import errors found: {dag_bag.import_errors}'
    print('=' * 20)

    # 2. the expected DAGs are loaded
    expected_dag_ids = ['produce_dag', 'update_db','run_data_quality']
    loaded_dag_ids = list(dag_bag.dags.keys())
    print(f'Loaded DAG IDs: {loaded_dag_ids}')
    for dag_id in expected_dag_ids:
        assert dag_id in loaded_dag_ids, f'DAG {dag_id} is missing'
    print('=' * 20)

    # 3. the number of DAGs is right
    assert dag_bag.size() == 3, f'Expected 3 DAGs, found {dag_bag.size()}'
    print(f'Number of DAGs: {dag_bag.size()}')
    print('=' * 20)

    # 4. each DAG has the expected number of tasks
    expected_task_counts = {'produce_dag': 5, 'update_db': 3 ,'run_data_quality':2}
    for dag_id, dag in dag_bag.dags.items():
        expected_count = expected_task_counts[dag_id]
        actual_count = len(dag.tasks)
        assert expected_count == actual_count, (
            f'DAG {dag_id} has {actual_count} tasks, expected {expected_count}'
        )
        print(f'DAG {dag_id} has {actual_count} tasks')