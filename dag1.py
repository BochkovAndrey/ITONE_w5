import pendulum
import boto3
import os
import pandas as pd
from sqlalchemy import create_engine
from airflow.decorators import dag
from airflow.operators.python import PythonOperator
from airflow.models import Variable
from airflow.providers.telegram.hooks.telegram import TelegramHook
import logging
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

PG_HOST = Variable.get("PG_HOST")
PG_PORT = Variable.get("PG_PORT")
PG_DATABASE = Variable.get("PG_DATABASE")
PG_USER = Variable.get("PG_USER")
PG_PASSWORD = Variable.get("PG_PASSWORD")

AWS_ACCESS_KEY_ID = Variable.get("AWS_ACCESS_KEY_ID")
AWS_SECRET_ACCESS_KEY = Variable.get("AWS_SECRET_ACCESS_KEY")

#Телега
log = logging.getLogger(__name__)
TELEGRAM_CHAT_ID = Variable.get("TELEGRAM_CHAT_ID") 

def get_telegram_hook():
    return TelegramHook(telegram_conn_id='telegram', chat_id=TELEGRAM_CHAT_ID)

def send_telegram_success_message(**context):
    dag_id = context['dag'].dag_id
    execution_date = context['data_interval_start']
    
    message = (
        f"✅✅✅ ETL процесс завершен УСПЕШНО! ✅✅✅\n"
        f"📅 DAG: {dag_id}\n"
        f"🕐 Дата выполнения: {execution_date}\n"
        f"🎉 Статус: Все задачи выполнены без ошибок!"
    )
    
    try:
        hook = get_telegram_hook()
        hook.send_message({'text': message})
        log.info("Success notification sent to Telegram")
    except Exception as e:
        log.error(f"Failed to send success notification: {e}")

def send_telegram_failure_message(context):
    dag_id = context['dag'].dag_id
    task_id = context['task_instance'].task_id
    execution_date = context['data_interval_start']
    exception = str(context.get('exception', 'Unknown error'))
    
    message = (
        f"❌❌❌ СБОЙ ETL ПРОЦЕССА! ❌❌❌\n"
        f"📅 DAG: {dag_id}\n"
        f"🔧 Упавшая задача: {task_id}\n"
        f"🕐 Время выполнения: {execution_date}\n"
        f"⚠️ Ошибка: ```\n{exception[:300]}\n```"  
    )
    
    try:
        hook = get_telegram_hook()
        hook.send_message({'text': message, 'parse_mode': 'Markdown'})
        log.info("Failure notification sent to Telegram")
    except Exception as e:
        log.error(f"Failed to send failure notification: {e}")

def send_dag_success_telegram(**context):
    send_telegram_success_message(**context)

def send_dag_failure_telegram(context):
    send_telegram_failure_message(context)


def load_s3_to_pg(ds_nodash: str, bucket: str, key: str, table_name: str):
    session = boto3.session.Session()
    s3_client = session.client(
        service_name='s3',
        endpoint_url='https://test.test',
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
    )
    s3_data = s3_client.get_object(
        Bucket=bucket,
        Key=f'{ds_nodash}_{key}'
    )

    df = pd.read_csv(s3_data)
    df['load_date'] = ds_nodash
    engine = create_engine(f'postgresql://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{PG_DATABASE}')
    
    df.to_sql(name=table_name,con=engine,if_exists='append',index=False, chunksize=10000)
    engine.dispose()

@dag(
    schedule_interval='0 * * * *', 
    start_date=pendulum.parse('2026-05-01'),
    catchup=True,
    is_paused_upon_creation=True,
    on_success_callback=send_dag_success_telegram, 
    on_failure_callback=send_dag_failure_telegram 
    )

def dag_1():
    bucket_files = {'file1.csv': 'test_pg_table_for_file1', 
                    'file2.csv': 'test_pg_table_for_file2', 
                    'file3.csv': 'test_pg_table_for_file3'}

    tasks = []
    for file in bucket_files:
        task = PythonOperator(
            task_id=f'fetch_{file.replace(".", "_")}',  
            python_callable=load_s3_to_pg,
            op_kwargs={'ds_nodash': '{{ds_nodash}}','bucket': 'sprint5','key': file, 'table_name': bucket_files[file]},
        )
        tasks.append(task)
    
    for i in range(len(tasks)-1):
        tasks[i] >> tasks[i+1]
    
    trigger_dq_dag = TriggerDagRunOperator(
        task_id='trigger_data_quality_dag',
        trigger_dag_id='dag_2_data_quality',  
        execution_date='{{ ds }}', 
        reset_dag_run=True, 
        wait_for_completion=False,  
        poke_interval=30,  
        allowed_states=['success'],  
        failed_states=['failed'], 
        conf={  # Передаем конфигурацию в DAG2
            'ds_nodash': '{{ ds_nodash }}',
            'execution_date': '{{ ds }}',
            'triggered_by_dag1': True,
            'loaded_files': list(bucket_files.keys()),
            'source_bucket': 'sprint5'
        },
        trigger_rule='all_success'  
    )
    
    if tasks:
        tasks[-1] >> trigger_dq_dag
    else:
        trigger_dq_dag


dag = dag_1()