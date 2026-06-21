from airflow.sdk import dag, task

@dag(
        dag_id='parallel_dag',
)
def parallel_dag():
    
    @task.python
    def extract_task(**kwargs):
        print('Extracting data...')
        ti = kwargs['ti']
        extracted_data_dict = {'api_extracted_data':[1,2,3]
                               , 'db_extracted_data':[4,5,6]
                               , 's3_extracted_data':[7,8,9]}
        ti.xcom_push(key='return_value', value=extracted_data_dict)

    @task.python
    def transform_task_api(**kwargs):
        ti = kwargs['ti']
        extracted_data = ti.xcom_pull(task_ids='extract_task')['api_extracted_data']
        print(f'Transforming API data: {extracted_data}...')
        transformed_data = [i*10 for i in extracted_data]
        ti.xcom_push(key='return_value', value=transformed_data)

    @task.python
    def transform_task_db(**kwargs):
        ti = kwargs['ti']
        extracted_data = ti.xcom_pull(task_ids='extract_task')['db_extracted_data']
        print(f'Transforming API data: {extracted_data}...')
        transformed_data = [i*50 for i in extracted_data]
        ti.xcom_push(key='return_value', value=transformed_data)

    @task.python
    def transform_task_s3(**kwargs):
        ti = kwargs['ti']
        extracted_data = ti.xcom_pull(task_ids='extract_task')['s3_extracted_data']
        print(f'Transforming API data: {extracted_data}...')
        transformed_data = [i*1000 for i in extracted_data]
        ti.xcom_push(key='return_value', value=transformed_data)
    
    @task.bash
    def load_task(**kwargs):
        ti = kwargs['ti']
        print('Loading_data...')
        api_data = ti.xcom_pull(task_ids='transform_task_api')
        db_data = ti.xcom_pull(task_ids='transform_task_db')
        s3_data = ti.xcom_pull(task_ids='transform_task_s3')
        return f"echo 'Loaded Data: {api_data}, {db_data}, {s3_data}'"

    # Definig task dependencies
    extract_task() >> [transform_task_api(), transform_task_db(), transform_task_s3()] >> load_task()

# Instantiating DAG
parallel_dag()