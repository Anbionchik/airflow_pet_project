from airflow.sdk import dag, task
from airflow.operators.bash import BashOperator

@dag(
        dag_id='operators_dag',
)
def operators_dag():
    
    @task.python
    def first_task():
        print('This is the first task')

    @task.python
    def second_task():
        print('This is the second task')
    
    @task.bash
    def bash_task_decorator():
        return "echo modern_bash"
    
    bash_task_object = BashOperator(
        task_id="bash_task_object"
        , bash_command="echo old_bash"
    )

    # Definig task dependencies
    first_task() >> second_task() >> bash_task_decorator() >> bash_task_object

# Instantiating DAG
operators_dag()