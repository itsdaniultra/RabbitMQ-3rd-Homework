import sys
import json
import os
import time
import uuid
import threading
import pika
from utils import (
    QUEUE_ETL_TASKS,
    QUEUE_STORAGE_RESPONSE,
    etl_task_queue,
    save_ack_queue,
    storage_save_queue,
    get_connection,
    declare_all_queues,
    parse_sgm_file,
    stable_hash
)


CHUNK_SIZE = 500


class ETLWorker:
    def __init__(self, etl_id, k):
        self.etl_id = etl_id
        self.k = k
        self.pending_acks = {}
        self.ack_lock = threading.Lock()

        # Dedicated publisher
        self.pub_conn = None
        self.pub_ch = None
        self.pub_lock = threading.Lock()

        print(f"ETL {etl_id} запущен (k={k})", flush=True)

    def _ensure_pub_channel(self):
        if self.pub_ch is None or self.pub_ch.is_closed:
            self.pub_conn = get_connection()
            self.pub_ch = self.pub_conn.channel()
            self.pub_ch.confirm_delivery()
            self.pub_ch.queue_declare(
                queue=storage_save_queue(self.etl_id), durable=True
            )
            self.pub_ch.queue_declare(
                queue=QUEUE_STORAGE_RESPONSE, durable=True
            )
        return self.pub_ch

    def publish(self, queue, msg, mandatory=True, max_retries=3):
        for attempt in range(max_retries):
            with self.pub_lock:
                try:
                    self._ensure_pub_channel().basic_publish(
                        exchange='', routing_key=queue, body=json.dumps(msg),
                        properties=pika.BasicProperties(delivery_mode=1),
                        mandatory=mandatory)
                    return True
                except pika.exceptions.UnroutableError as e:

                    print(f"ETL {self.etl_id}: Unroutable to '{queue}': {e}",
                        flush=True)
                    return False
                except Exception as e:
                    print(f"ETL {self.etl_id}: publish err to '{queue}' "
                        f"(attempt {attempt+1}/{max_retries}): {e}", flush=True)
                    self.pub_ch = None
                    self.pub_conn = None
            if attempt < max_retries - 1:
                time.sleep(0.5 * (attempt + 1))
        return False

    def process(self, ch, method, props, body):
        try:
            task = json.loads(body)
            if task.get('etl_id') != self.etl_id:
                ch.basic_ack(delivery_tag=method.delivery_tag)
                return

            files = task['files']
            mode = task['mode']
            load_id = task.get('load_id')
            print(f"ETL {self.etl_id}: {len(files)} files mode={mode}", flush=True)

            batch = []
            for fp in files:
                if not os.path.exists(fp):
                    continue
                for title, filename in parse_sgm_file(fp):
                    if mode == 'h' and (stable_hash(title) % self.k) != self.etl_id:
                        continue
                    batch.append([title, filename])

            chunks = [batch[i:i+CHUNK_SIZE] for i in range(0, len(batch), CHUNK_SIZE)]
            total_chunks = len(chunks)

            if total_chunks == 0:
                if load_id:
                    self.publish(QUEUE_STORAGE_RESPONSE, {
                        'status': 'etl_done', 'etl_id': self.etl_id,
                        'titles_count': 0, 'load_id': load_id})
                ch.basic_ack(delivery_tag=method.delivery_tag)
                return

            batch_id = uuid.uuid4().hex
            tracker = {'remaining': total_chunks, 'load_id': load_id,
                    'titles_count': len(batch)}
            with self.ack_lock:
                for idx in range(total_chunks):
                    self.pending_acks[f"{batch_id}_{idx}"] = tracker

            save_q = storage_save_queue(self.etl_id)
            ok = 0
            failed_ids = []
            for idx, chunk in enumerate(chunks):
                if self.publish(save_q, {'storage_id': self.etl_id,
                                        'batch_id': f"{batch_id}_{idx}",
                                        'batch': chunk}):
                    ok += 1
                else:
                    failed_ids.append(idx)

            print(f"ETL {self.etl_id}: {ok}/{total_chunks} chunks "
                f"({len(batch)} titles)", flush=True)

            # --- NEW: unregister chunks that never made it to storage ---
            if failed_ids:
                fire_done = False
                with self.ack_lock:
                    for idx in failed_ids:
                        if self.pending_acks.pop(f"{batch_id}_{idx}", None) \
                                is not None:
                            tracker['remaining'] -= 1
                    if tracker['remaining'] <= 0 and load_id:
                        fire_done = True
                if fire_done:
                    self.publish(QUEUE_STORAGE_RESPONSE, {
                        'status': 'etl_done', 'etl_id': self.etl_id,
                        'titles_count': len(batch), 'load_id': load_id})

            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as e:
            print(f"ETL {self.etl_id} err: {e}", flush=True)
            try:
                ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception:
                pass

    def handle_save_ack(self, ch, method, props, body):
        try:
            data = json.loads(body)
            chunk_id = data.get('batch_id')
            with self.ack_lock:
                tracker = self.pending_acks.pop(chunk_id, None)

            if tracker is None:
                ch.basic_ack(delivery_tag=method.delivery_tag)
                return

            tracker['remaining'] -= 1
            done = tracker['remaining'] <= 0

            if done and tracker.get('load_id'):
                self.publish(QUEUE_STORAGE_RESPONSE, {
                    'status': 'etl_done',
                    'etl_id': self.etl_id,
                    'titles_count': tracker['titles_count'],
                    'load_id': tracker['load_id']
                })
                print(f"ETL {self.etl_id}: подтверждено "
                      f"{tracker['titles_count']} заголовков", flush=True)

            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as e:
            print(f"ETL {self.etl_id} save_ack error: {e}", flush=True)
            try:
                ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception:
                pass

    def consume(self, queue, callback, prefetch=10):
        conn = get_connection()
        ch = conn.channel()
        ch.queue_declare(queue=queue, durable=True)
        ch.basic_qos(prefetch_count=prefetch)
        ch.basic_consume(queue=queue, on_message_callback=callback, auto_ack=False)
        print(f"ETL {self.etl_id} слушает: {queue}",
              flush=True)
        try:
            ch.start_consuming()
        except Exception as e:
            print(f"ETL {self.etl_id} consume({queue}) error: {e}", flush=True)

    def run(self):
        conn = get_connection()
        ch = conn.channel()
        declare_all_queues(ch)
        conn.close()

        threading.Thread(
            target=self.consume,
            args=(etl_task_queue(self.etl_id), self.process, 1),
            daemon=True
        ).start()

        threading.Thread(
            target=self.consume,
            args=(save_ack_queue(self.etl_id), self.handle_save_ack, 200),
            daemon=True
        ).start()

        print(f"ETL {self.etl_id} готов...", flush=True)
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print(f"ETL {self.etl_id} остановлен")


if __name__ == '__main__':
    if len(sys.argv) < 3:
        print("Использование: python etl_worker.py <etl_id> <k>")
        sys.exit(1)
    ETLWorker(int(sys.argv[1]), int(sys.argv[2])).run()