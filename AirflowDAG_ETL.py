from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2023, 1, 1),
    'retries': 1,
}

with DAG(
        dag_id='sales_etl_pipeline',
        default_args=default_args,
        schedule_interval='@daily',
        catchup=False,
        tags=['sales', 'etl', 'data_pipeline']
) as dag:

    def dummy_task(task_id):
        print(f"Running {task_id}")

    preflight_check = PythonOperator(
        task_id='preflight_check',
        python_callable=lambda: dummy_task('preflight_check')
    )

    # Raw Layer
    raw_ingest_tasks = []
    for source in ['stores', 'Orders', 'customers', 'orderItems', 'products']:
        task = PythonOperator(
            task_id=f'raw_ingest_{source}',
            python_callable=lambda s=source: dummy_task(f'raw_ingest_{s}')
        )
        raw_ingest_tasks.append(task)
    print(f"{raw_ingest_tasks}")
    # Staging Layer
    validate_data = PythonOperator(
        task_id='validate_validate_data',
        python_callable=lambda: dummy_task('validate_validate_data')
    )
    # print(f"{validate_data}")

    # Transform Layer - Dimensions
    dim_tasks = []
    for dim in ['orderItems', 'Customers', 'Orders', 'Products', 'Stores']:
        task = PythonOperator(
            task_id=f'dim_Dim_{dim}',
            python_callable=lambda d=dim: dummy_task(f'dim_Dim_{d}')
        )
        dim_tasks.append(task)
    # print(f"{dim_tasks}")
    # Transform Layer - Facts
    fact_tasks = []
    for fact in ['sales', 'customerSales', 'dailySalesSummary']:
        task = PythonOperator(
            task_id=f'fact_fact_{fact}',
            python_callable=lambda f=fact: dummy_task(f'fact_fact_{f}')
        )
        fact_tasks.append(task)
    # print(f"{fact_tasks}")
    # DAG Dependencies
    preflight_check >> raw_ingest_tasks >> validate_data >> dim_tasks + fact_tasks