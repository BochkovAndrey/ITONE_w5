import pendulum
import boto3
import pandas as pd
from sqlalchemy import create_engine, text
from airflow.decorators import dag
from airflow.operators.python import PythonOperator
from airflow.models import Variable
from airflow.providers.telegram.hooks.telegram import TelegramHook
import logging
from datetime import datetime

# Переменные подключения
PG_HOST = Variable.get("PG_HOST")
PG_PORT = Variable.get("PG_PORT")
PG_DATABASE = Variable.get("PG_DATABASE")
PG_USER = Variable.get("PG_USER")
PG_PASSWORD = Variable.get("PG_PASSWORD")

AWS_ACCESS_KEY_ID = Variable.get("AWS_ACCESS_KEY_ID")
AWS_SECRET_ACCESS_KEY = Variable.get("AWS_SECRET_ACCESS_KEY")

# Телега
log = logging.getLogger(__name__)
TELEGRAM_CHAT_ID = Variable.get("TELEGRAM_CHAT_ID")

def get_telegram_hook():
    return TelegramHook(telegram_conn_id='telegram', chat_id=TELEGRAM_CHAT_ID)

def send_dq_failure_message(context):
    dag_id = context['dag'].dag_id
    task_id = context['task_instance'].task_id
    execution_date = context['data_interval_start']
    
    message = (
        f"⚠️⚠️⚠️ DQ ПРОВАЛЕНА! ⚠️⚠️⚠️\n"
        f"📅 DAG: {dag_id}\n"
        f"🔧 Задача: {task_id}\n"
        f"🕐 Дата выполнения: {execution_date}\n"
        f"❌ Несоответствие количества строк в исходном файле и в таблице!"
    )
    
    try:
        hook = get_telegram_hook()
        hook.send_message({'text': message})
        log.info("DQ failure notification sent to Telegram")
    except Exception as e:
        log.error(f"Failed to send DQ notification: {e}")



def check_row_count_match(ds_nodash: str, bucket: str, file_name: str, table_name: str):
    start_time = datetime.now()
    session = boto3.session.Session()
    s3_client = session.client(
        service_name='s3',
        endpoint_url='https://test.test',
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
    )
    
    engine = create_engine(f'postgresql://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{PG_DATABASE}')
    source_row_count = None
    target_row_count = None
    row_count_match = False
    check_status = "FAILED"
    error_message = None
    
    try:
        s3_key = f'{ds_nodash}_{file_name}'       
        s3_data = s3_client.get_object(Bucket=bucket, Key=s3_key)
        df = pd.read_csv(s3_data)
        source_row_count = len(df)

        with engine.connect() as conn:
            query = text(f"""
                SELECT COUNT(*) 
                FROM {table_name} 
                WHERE load_date = :load_date
            """)
            result = conn.execute(query, {"load_date": ds_nodash})
            target_row_count = result.scalar()
        
        log.info(f"Target table {table_name} has {target_row_count} rows for date {ds_nodash}")
        
        row_count_match = (source_row_count == target_row_count)
        row_count_difference = abs(source_row_count - target_row_count)
        
        if row_count_match:
            check_status = "SUCCESS"
            log.info(f"✅ DQ check PASSED for {file_name}: {source_row_count} == {target_row_count}")
        else:
            check_status = "FAILED"
            error_message = f"Row count mismatch: source={source_row_count}, target={target_row_count}, diff={row_count_difference}"
            log.warning(f"❌ DQ check FAILED for {file_name}: {error_message}")
        
        execution_time = (datetime.now() - start_time).total_seconds()
        
        insert_query = text("""
            INSERT INTO data_quality_checks (
                dag_run_date, file_name, table_name, 
                source_row_count, target_row_count, 
                row_count_match, row_count_difference, 
                check_status, error_message, execution_time_seconds
            ) VALUES (
                :dag_run_date, :file_name, :table_name,
                :source_row_count, :target_row_count,
                :row_count_match, :row_count_difference,
                :check_status, :error_message, :execution_time_seconds
            )
        """)
        
        with engine.connect() as conn:
            conn.execute(insert_query, {
                "dag_run_date": ds_nodash,
                "file_name": file_name,
                "table_name": table_name,
                "source_row_count": source_row_count,
                "target_row_count": target_row_count,
                "row_count_match": row_count_match,
                "row_count_difference": row_count_difference,
                "check_status": check_status,
                "error_message": error_message,
                "execution_time_seconds": execution_time
            })
            conn.commit()
        
        if not row_count_match:
            raise ValueError(error_message)
        
    except Exception as e:
        log.error(f"DQ check error for {file_name}: {str(e)}")
        
        try:
            execution_time = (datetime.now() - start_time).total_seconds()
            with engine.connect() as conn:
                insert_query = text("""
                    INSERT INTO data_quality_checks (
                        dag_run_date, file_name, table_name,
                        source_row_count, target_row_count,
                        row_count_match, row_count_difference,
                        check_status, error_message, execution_time_seconds
                    ) VALUES (
                        :dag_run_date, :file_name, :table_name,
                        :source_row_count, :target_row_count,
                        :row_count_match, :row_count_difference,
                        :check_status, :error_message, :execution_time_seconds
                    )
                """)
                conn.execute(insert_query, {
                    "dag_run_date": ds_nodash,
                    "file_name": file_name,
                    "table_name": table_name,
                    "source_row_count": source_row_count if source_row_count else 0,
                    "target_row_count": target_row_count if target_row_count else 0,
                    "row_count_match": False,
                    "row_count_difference": abs((source_row_count or 0) - (target_row_count or 0)),
                    "check_status": "ERROR",
                    "error_message": str(e)[:500],
                    "execution_time_seconds": execution_time
                })
                conn.commit()
        except Exception as db_error:
            log.error(f"Failed to save error to DQ table: {db_error}")
        
        raise  # Перебрасываем исключение для Airflow
    
    finally:
        engine.dispose()
    
    return {
        "file_name": file_name,
        "source_count": source_row_count,
        "target_count": target_row_count,
        "match": row_count_match
    }

def check_all_files(**context):
    ds_nodash = context['ds_nodash']
    bucket = 'sprint6'
    
    bucket_files = {
        'file1.csv': 'test_pg_table_for_file1',
        'file2.csv': 'test_pg_table_for_file2',
        'file3.csv': 'test_pg_table_for_file3'
    }
    
    results = []
    all_passed = True
    
    for file_name, table_name in bucket_files.items():
        try:
            result = check_row_count_match(ds_nodash, bucket, file_name, table_name)
            results.append(result)
            if not result['match']:
                all_passed = False
        except Exception as e:
            all_passed = False
            log.error(f"DQ check failed for {file_name}: {e}")
    
    context['ti'].xcom_push(key='dq_results', value=results)
    context['ti'].xcom_push(key='dq_all_passed', value=all_passed)
    
    if not all_passed:
        raise ValueError("Data Quality checks failed for one or more files")
    
    return results

#телега
def generate_dq_report(**context):
    ds_nodash = context['ds_nodash']
    results = context['ti'].xcom_pull(key='dq_results', task_ids='run_dq_checks')
    all_passed = context['ti'].xcom_pull(key='dq_all_passed', task_ids='run_dq_checks')
    
    if not results:
        return
    
    if all_passed:
        message = f"✅✅✅ DQ ПРОВЕРКА ПРОЙДЕНА ✅✅✅\n\n📅 Дата: {ds_nodash}\n"
        for result in results:
            message += f"\n📄 {result['file_name']}:\n"
            message += f"   Source: {result['source_count']} строк\n"
            message += f"   Target: {result['target_count']} строк\n"
            message += f"   ✅ Совпадает"
    else:
        message = f"⚠️⚠️⚠️ DQ ПРОВЕРКА НЕ ПРОЙДЕНА ⚠️⚠️⚠️\n\n📅 Дата: {ds_nodash}\n"
        for result in results:
            status = "✅" if result['match'] else "❌"
            message += f"\n{status} {result['file_name']}:\n"
            message += f"   Source: {result['source_count']} строк\n"
            message += f"   Target: {result['target_count']} строк\n"
            if not result['match']:
                diff = abs(result['source_count'] - result['target_count'])
                message += f"   Разница: {diff} строк"
    
    try:
        hook = get_telegram_hook()
        hook.send_message({'text': message})
        log.info("DQ report sent to Telegram")
    except Exception as e:
        log.error(f"Failed to send DQ report: {e}")


@dag(
    schedule_interval=None      #'0 * * * *',
    start_date=pendulum.parse('2026-05-01'),
    catchup=False,
    is_paused_upon_creation=True,
    on_failure_callback=send_dq_failure_message
)
def dag_2_data_quality():



    run_dq_checks_task = PythonOperator(
        task_id='run_dq_checks',
        python_callable=check_all_files,
        provide_context=True
    )
    
    generate_report_task = PythonOperator(
        task_id='generate_dq_report',
        python_callable=generate_dq_report,
        provide_context=True
    )
    
    run_dq_checks_task >> generate_report_task

dag_2 = dag_2_data_quality()