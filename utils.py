import pika
import re
import json
import os
import hashlib
from bs4 import BeautifulSoup

RABBITMQ_HOST = 'localhost'

QUEUE_MANAGER_COMMANDS   = 'manager_commands'
QUEUE_ETL_TASKS          = 'etl_tasks'
QUEUE_STORAGE_RESPONSE   = 'storage_response'
QUEUE_STORAGE_HEARTBEAT  = 'storage_heartbeat'

QUEUE_STORAGE_SAVE_BASE      = 'storage_save'
QUEUE_STORAGE_FIND_BASE      = 'storage_find'
QUEUE_SAVE_ACK_BASE          = 'save_ack'
QUEUE_ETL_TASKS_BASE         = 'etl_tasks'
QUEUE_STORAGE_REPLICATE_BASE = 'storage_replicate'
QUEUE_STORAGE_CONTROL_BASE   = 'storage_control'
QUEUE_MANAGER_ELECTION_BASE  = 'manager_election'

MAX_STORAGES = 100


def etl_task_queue(etl_id):            return f"{QUEUE_ETL_TASKS_BASE}_{etl_id}"
def storage_save_queue(slot):          return f"{QUEUE_STORAGE_SAVE_BASE}_{slot}"
def storage_find_queue(slot):          return f"{QUEUE_STORAGE_FIND_BASE}_{slot}"
def save_ack_queue(etl_id):            return f"{QUEUE_SAVE_ACK_BASE}_{etl_id}"
def storage_replicate_queue(slot):     return f"{QUEUE_STORAGE_REPLICATE_BASE}_{slot}"
def storage_control_queue(slot):       return f"{QUEUE_STORAGE_CONTROL_BASE}_{slot}"
def manager_election_queue(mid):       return f"{QUEUE_MANAGER_ELECTION_BASE}_{mid}"


def all_queues(k=MAX_STORAGES, total_managers=MAX_STORAGES + 1):
    qs = [QUEUE_MANAGER_COMMANDS, QUEUE_ETL_TASKS,
          QUEUE_STORAGE_RESPONSE, QUEUE_STORAGE_HEARTBEAT]
    for i in range(k):
        qs.append(etl_task_queue(i))
        qs.append(storage_save_queue(i))
        qs.append(storage_find_queue(i))
        qs.append(save_ack_queue(i))
        qs.append(storage_replicate_queue(i))
        qs.append(storage_control_queue(i))
    for m in range(total_managers):
        qs.append(manager_election_queue(m))
    return qs


def get_connection():
    return pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))


def declare_all_queues(channel, k=MAX_STORAGES, total_managers=MAX_STORAGES + 1):
    for q in all_queues(k, total_managers):
        channel.queue_declare(queue=q, durable=True)


def publish(queue, message_dict):
    conn = get_connection()
    ch = conn.channel()
    ch.queue_declare(queue=queue, durable=True)
    ch.basic_publish(exchange='', routing_key=queue,
                     body=json.dumps(message_dict),
                     properties=pika.BasicProperties(delivery_mode=1))
    conn.close()


def parse_sgm_file(filepath):
    try:
        with open(filepath, 'r', encoding='latin-1') as f:
            content = f.read()
        content = re.sub(r'<!DOCTYPE[^>]*>', '', content, flags=re.IGNORECASE)
        first = content.find('<REUTERS')
        if first > 0:
            content = content[first:]
        soup = BeautifulSoup(f"<root>{content}</root>", 'lxml-xml')
        filename = os.path.basename(filepath)
        titles = []
        for tag in soup.find_all('TITLE'):
            clean = re.sub(r'[<>]', '', tag.get_text(strip=True)).strip()
            if clean:
                titles.append((clean, filename))
        return titles
    except Exception as e:
        print(f"Ошибка парсинга {filepath}: {e}")
        return []


def get_sgm_files(folder):
    if not os.path.exists(folder):
        return []
    return sorted(os.path.join(folder, f) for f in os.listdir(folder)
                  if f.lower().endswith('.sgm'))


def stable_hash(s):
    return int(hashlib.md5(s.encode('utf-8')).hexdigest(), 16)


BASE_DIR = os.path.dirname(os.path.abspath(__file__))

def storage_folder(slot):
    return os.path.join(BASE_DIR, f"storage_{slot}")

def storage_data_file(slot):
    return os.path.join(storage_folder(slot), "data.json")

def storage_map_file(slot, mapper_idx):
    return os.path.join(storage_folder(slot), f"map_{mapper_idx}.json")

def manager_folder():
    return os.path.join(BASE_DIR, "manager")

def combiner_file(slot):
    return os.path.join(manager_folder(), f"combiner_{slot}.json")

def index_file():
    return os.path.join(manager_folder(), "index.json")