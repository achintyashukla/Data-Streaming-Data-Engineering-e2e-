from datatime import datetime
from airflow import DAG
from airflow.operators.bash_operator import PythonOperator
from kafka import KafkaProducer

import json
import requests

defauly_args = {
    'owner': 'airflow',
    'start_date': datetime.now(),
    'retries': 1,
}

def get_data():
    res = requests.get('https://randomuser.me/api/')
    res = res.json()['results'][0] # get the first user

    return res

def format_data(res):
    data = {}
    location = res['location']
    data['id'] = uuid.uuid4()
    data['first_name'] = res['name']['first']
    data['last_name'] = res['name']['last']
    data['gender'] = res['gender']
    data['address'] = f"{str(location['street']['number'])} {location['street']['name']}, {location['city']}, {location['state']}, {location['country']}"
    data['post_code'] = location['postcode']
    data['email'] = res['email']
    data['username'] = res['login']['username']
    data['dob'] = res['dob']['date']
    data['registered_date'] = res['registered']['date']
    data['phone'] = res['phone']
    data['picture'] = res['picture']['medium']

    return data

def stream_data():
    res = get_data()
    data = format_data(res)

    producer = KafkaProducer(bootstrap_servers = 'localhost:9092', max_block_ms = 5000)
    producer.send('user_data', json.dumps(data).encode('utf-8'))
    producer.flush()

    return 'Data streamed to Kafka'


with DAG('user_automation', 
    defauly_args = defauly_args,
    schedule_interval = '@daily',
    catchup = False
    ) as dag:

    streaming_task = PythonOperator(
        task_id = 'stream_data_from_api',
        python_callable = stream_data,
        provide_context = True,
    )