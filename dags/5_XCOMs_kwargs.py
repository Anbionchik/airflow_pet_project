from airflow.sdk import dag, task

@dag(
        dag_id='xcoms_dag_manual',
)
def xcoms_dag_manual():
    
    @task.python
    def first_task(**kwargs):
        # extracting 'ti' from kwargs to push XCOMs manually
        ti = kwargs['ti']

        print('Extracting data...')
        fetched_data = {"data": [1, 2, 3, 4]}
        ti.xcom_push(key='return_result', value=fetched_data)

    @task.python
    def second_task(**kwargs):
        # pulling 'ti' from kwargs to push XCOMs manually
        ti = kwargs['ti']
        print('Transforming data...')
        fetched_data = ti.xcom_pull(task_ids='first_task', key='return_result')['data']
        
        transformed_data = fetched_data*2
        transformed_data_dict = {'transf_data':transformed_data}

        ti.xcom_push(key='return_result', value=transformed_data_dict)
    
    @task.python
    def third_task(**kwargs):
        ti = kwargs['ti']

        load_data = ti.xcom_pull(task_ids='second_task', key='return_result')
        print('Loading_data...')
        return load_data

    # Definig task dependencies
    first_task() >> second_task() >> third_task()

# Instantiating DAG
xcoms_dag_manual()