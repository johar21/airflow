from airflow.sdk import dag, task

@dag(
    dag_id="versioned_dag"
)
def versioned_dag():
    
    @task.python
    def first_task():
        print("My first task")

    @task.python
    def second_task():
        print("My second task")

    @task.python
    def third_task():
        print("My third task")

    first=first_task()
    second=second_task()
    third=third_task()


    first >> second >> third
 
versioned_dag()