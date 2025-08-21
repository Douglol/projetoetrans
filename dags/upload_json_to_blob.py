from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from azure.storage.blob import BlobServiceClient
from ong_extractor import ONGExtractor  # importa o script

AZURE_CONN_STR = "******"
CONTAINER_NAME = "******"
BLOB_NAME = "dados_api.json"
LOCAL_FILE_PATH = "******/dados_api.json"

def fetch_api_data():
    extractor = ONGExtractor()
    data = extractor.gerar_relatorio_estatisticas()  # retorna dict
    return data  # Airflow coloca no XCom

def upload_to_blob(ti):
    data = ti.xcom_pull(task_ids='fetch_api_data')  # pega dict
    from io import BytesIO
    import json
    blob_service_client = BlobServiceClient.from_connection_string(AZURE_CONN_STR)
    blob_client = blob_service_client.get_blob_client(container=CONTAINER_NAME, blob=BLOB_NAME)
    
    bio = BytesIO()
    bio.write(json.dumps(data).encode('utf-8'))
    bio.seek(0)
    
    blob_client.upload_blob(bio, overwrite=True)

default_args = {'start_date': datetime(2025, 8, 7)}

with DAG(
    "upload_json_api_to_azure_blob",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False
) as dag:

    task_fetch = PythonOperator(
        task_id="fetch_api_data",
        python_callable=fetch_api_data
    )

    task_upload = PythonOperator(
        task_id="upload_to_blob",
        python_callable=upload_to_blob
    )

    task_fetch >> task_upload
