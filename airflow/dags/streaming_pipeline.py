from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
from datetime import datetime, timedelta
import logging

# Default arguments
default_args = {
    'owner': 'dataflow_insight',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

# DAG definition
dag = DAG(
    'dataflow_insight_streaming_pipeline',
    default_args=default_args,
    description='Real-time delivery prediction streaming pipeline',
    schedule_interval=None,  # Manual trigger or continuous run
    catchup=False,
    tags=['streaming', 'ml', 'spark'],
)

# Task 1: Check services health
def check_services_health():
    """Check if required services are running"""
    import requests
    from pymongo import MongoClient
    import psycopg2
    
    logger = logging.getLogger(__name__)
    
    # Check FastAPI
    try:
        response = requests.get("http://fastapi:8000/health", timeout=5)
        if response.status_code == 200:
            logger.info(" FastAPI is healthy")
        else:
            raise Exception(f"FastAPI health check failed: {response.status_code}")
    except Exception as e:
        logger.error(f" FastAPI health check failed: {str(e)}")
        raise
    
    # Check MongoDB
    try:
        client = MongoClient("mongodb://mongodb:27017/", serverSelectionTimeoutMS=5000)
        client.server_info()
        logger.info(" MongoDB is healthy")
        client.close()
    except Exception as e:
        logger.error(f" MongoDB health check failed: {str(e)}")
        raise
    
    # Check PostgreSQL
    try:
        conn = psycopg2.connect(
            host="postgres",
            port="5432",
            database="dataflow_insight",
            user="dataflow_user",
            password="dataflow_pass",
            connect_timeout=5
        )
        conn.close()
        logger.info("PostgreSQL is healthy")
    except Exception as e:
        logger.error(f"PostgreSQL health check failed: {str(e)}")
        raise
    
    logger.info("All services are healthy!")

check_services = PythonOperator(
    task_id='check_services_health',
    python_callable=check_services_health,
    dag=dag,
)

# Task 2: Verify model availability
def verify_model_exists():
    """Verify that trained model exists"""
    import os
    
    logger = logging.getLogger(__name__)
    model_path = "/home/jovyan/work/models/pipeline_random_forest"
    
    if os.path.exists(model_path):
        logger.info(f"Model found at {model_path}")
    else:
        raise FileNotFoundError(f"Model not found at {model_path}. Please train the model first!")

verify_model = PythonOperator(
    task_id='verify_model_exists',
    python_callable=verify_model_exists,
    dag=dag,
)

# Task 3: Start WebSocket-TCP Bridge (runs in background)
start_bridge = BashOperator(
    task_id='start_websocket_tcp_bridge',
    bash_command='cd /home/jovyan/work && python websocket_tcp_bridge.py &',
    dag=dag,
)

# Task 4: Wait for bridge to be ready
def wait_for_bridge():
    """Wait for the bridge to establish connection"""
    import socket
    import time
    
    logger = logging.getLogger(__name__)
    max_retries = 30
    retry_delay = 2
    
    for i in range(max_retries):
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(2)
            result = sock.connect_ex(('websocket-bridge', 9999))
            sock.close()
            
            if result == 0:
                logger.info("Bridge is ready and accepting connections")
                return
            else:
                logger.info(f"Waiting for bridge... ({i+1}/{max_retries})")
                time.sleep(retry_delay)
        except Exception as e:
            logger.info(f"Bridge not ready yet: {str(e)}")
            time.sleep(retry_delay)
    
    raise Exception("Bridge failed to start within timeout period")

wait_bridge = PythonOperator(
    task_id='wait_for_bridge_ready',
    python_callable=wait_for_bridge,
    dag=dag,
)

# Task 5: Start Spark Streaming
start_streaming = BashOperator(
    task_id='start_spark_streaming',
    bash_command='cd /home/jovyan/work && spark-submit --packages org.postgresql:postgresql:42.6.0,org.mongodb.spark:mongo-spark-connector_2.12:10.2.0 spark_streaming.py',
    dag=dag,
)

# Task 6: Monitor streaming health
def monitor_streaming_health():
    """Monitor the streaming pipeline"""
    import time
    from pymongo import MongoClient
    
    logger = logging.getLogger(__name__)
    
    # Wait a bit for data to flow
    time.sleep(30)
    
    # Check if data is being written to MongoDB
    client = MongoClient("mongodb://mongodb:27017/")
    db = client["dataflow_insight"]
    
    collections_to_check = ["overall_statistics", "market_insights", "shipping_insights"]
    
    for collection_name in collections_to_check:
        collection = db[collection_name]
        count = collection.count_documents({})
        
        if count > 0:
            logger.info(f"Collection '{collection_name}' has {count} documents")
        else:
            logger.warning(f"Collection '{collection_name}' is empty")
    
    client.close()
    logger.info("Streaming pipeline is processing data!")

monitor_health = PythonOperator(
    task_id='monitor_streaming_health',
    python_callable=monitor_streaming_health,
    dag=dag,
)

# Task dependencies
check_services >> verify_model >> start_bridge >> wait_bridge >> start_streaming >> monitor_health
