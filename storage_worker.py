import sys
import json
import os
import re
import threading
import time
import pika
from utils import (
    QUEUE_STORAGE_RESPONSE,
    QUEUE_STORAGE_HEARTBEAT,
    save_ack_queue,
    storage_save_queue,
    storage_find_queue,
    storage_replicate_queue,
    storage_control_queue,
    get_connection,
    declare_all_queues,
    storage_folder,
    storage_data_file,
)

def _tokenize(text):
        return re.findall(r'[a-z0-9]+', text.lower())


class StorageWorker:
    def __init__(self, slot, role):
        self.slot = slot
        self.role = role
        self.titles = {}
        self.taken_over = False
        self._save_counter = 0
        self.pub_conn = None
        self.pub_ch = None
        self.pub_lock = threading.Lock()
        print(f"Storage slot={slot} role={role} started", flush=True)

    def _ensure_pub_channel(self):
        if self.pub_ch is None or self.pub_ch.is_closed:
            self.pub_conn = get_connection()
            self.pub_ch = self.pub_conn.channel()
            self.pub_ch.confirm_delivery()
            for q in (save_ack_queue(self.slot),
                      QUEUE_STORAGE_RESPONSE,
                      storage_replicate_queue(self.slot),
                      QUEUE_STORAGE_HEARTBEAT):
                self.pub_ch.queue_declare(queue=q, durable=True)
        return self.pub_ch

    def publish(self, queue, msg):
        with self.pub_lock:
            try:
                self._ensure_pub_channel().basic_publish(
                    exchange='', routing_key=queue, body=json.dumps(msg),
                    properties=pika.BasicProperties(delivery_mode=1))
                return True
            except Exception as e:
                print(f"Storage {self.slot} {self.role}: publish err {e}", flush=True)
                self.pub_ch = None; self.pub_conn = None
                return False

    def _save_local(self, batch):
        for item in batch:
            self.titles[(item[0], item[1])] = True
        self._save_counter += 1
        if self._save_counter % 5 == 0 or self._save_counter == 1:
            print(f"Storage {self.slot} {self.role}: chunks={self._save_counter}, "
                  f"titles={len(self.titles)}", flush=True)

    def _purge_local(self, data, send_response):
        self.titles.clear()
        print(f"Storage {self.slot} {self.role}: purged", flush=True)
        if send_response:
            rid = data.get('request_id')
            if rid:
                self.publish(QUEUE_STORAGE_RESPONSE, {
                    'request_id': rid, 'storage_id': self.slot,
                    'status': 'purged'})

    # dump handler
    def _handle_dump(self, data):
        folder = storage_folder(self.slot)
        os.makedirs(folder, exist_ok=True)
        data_list = [[t, fn] for (t, fn) in self.titles]
        with open(storage_data_file(self.slot), 'w', encoding='utf-8') as f:
            json.dump(data_list, f)
        print(f"Storage {self.slot} {self.role}: dumped {len(data_list)} titles",
              flush=True)
        self.publish(QUEUE_STORAGE_RESPONSE, {
            'status': 'dump_done', 'storage_id': self.slot,
            'build_id': data.get('build_id')})

    def handle_save_primary(self, ch, method, props, body):
        try:
            data = json.loads(body)
            if data.get('command') == 'purge':
                self._purge_local(data, send_response=False)
                self.publish(storage_replicate_queue(self.slot), data)
                ch.basic_ack(delivery_tag=method.delivery_tag)
                return
            if data.get('command') == 'dump':
                self._handle_dump(data)
                ch.basic_ack(delivery_tag=method.delivery_tag)
                return
            self._save_local(data.get('batch', []))
            self.publish(storage_replicate_queue(self.slot), data)
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as e:
            print(f"Storage {self.slot} primary save err: {e}", flush=True)
            try: ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception: pass

    def handle_find(self, ch, method, props, body):
        try:
            data = json.loads(body)
            rid = data['request_id']
            word = data.get('word', '').lower()
            query_tokens = _tokenize(word)

            if not query_tokens:
                results = []
            else:
                results = []
                for (t, f) in self.titles:
                    t_tokens = set(_tokenize(t))

                    if all(qt in t_tokens for qt in query_tokens):
                        results.append([t, f, self.slot])

            self.publish(QUEUE_STORAGE_RESPONSE, {
                'request_id': rid, 'storage_id': self.slot,
                'results': results, 'titles_count': len(self.titles)})
            print(f"Storage {self.slot} {self.role}: '{word}' -> {len(results)} "
                f"(total {len(self.titles)})", flush=True)
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as e:
            print(f"Storage {self.slot} find err: {e}", flush=True)
            try: ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception: pass

    def handle_replica_save(self, ch, method, props, body):
        try:
            data = json.loads(body)
            if data.get('command') == 'purge':
                self._purge_local(data, send_response=True)
                ch.basic_ack(delivery_tag=method.delivery_tag)
                return
            if data.get('command') == 'dump':
                self._handle_dump(data)
                ch.basic_ack(delivery_tag=method.delivery_tag)
                return
            self._save_local(data.get('batch', []))
            bid = data.get('batch_id')
            if bid:
                self.publish(save_ack_queue(self.slot),
                             {'storage_id': self.slot, 'batch_id': bid})
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as e:
            print(f"Storage {self.slot} replica-save err: {e}", flush=True)
            try: ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception: pass

    def handle_control(self, ch, method, props, body):
        try:
            data = json.loads(body)
            if data.get('command') == 'takeover' and not self.taken_over:
                print(f"Storage {self.slot} replica TAKEOVER", flush=True)
                self.taken_over = True
                threading.Thread(
                    target=self.consume,
                    args=(storage_save_queue(self.slot),
                          self.handle_replica_save, 50), daemon=True).start()
                threading.Thread(
                    target=self.consume,
                    args=(storage_find_queue(self.slot),
                          self.handle_find, 5), daemon=True).start()
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as e:
            print(f"Storage {self.slot} control err: {e}", flush=True)
            try: ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception: pass

    def heartbeat_loop(self):
        while True:
            role = 'primary' if (self.role == 'primary' or self.taken_over) \
                   else 'replica'
            self.publish(QUEUE_STORAGE_HEARTBEAT,
                         {'slot': self.slot, 'role': role})
            time.sleep(2)

    def consume(self, queue, callback, prefetch=10):
        try:
            conn = get_connection()
            ch = conn.channel()
            ch.queue_declare(queue=queue, durable=True)
            ch.basic_qos(prefetch_count=prefetch)
            ch.basic_consume(queue=queue, on_message_callback=callback,
                             auto_ack=False)
            print(f"Storage {self.slot} {self.role} consuming: {queue}", flush=True)
            ch.start_consuming()
        except Exception as e:
            print(f"Storage {self.slot} consume({queue}) err: {e}", flush=True)

    def run(self):
        conn = get_connection()
        ch = conn.channel()
        declare_all_queues(ch)
        conn.close()

        if self.role == 'primary':
            threading.Thread(
                target=self.consume,
                args=(storage_save_queue(self.slot), self.handle_save_primary, 50),
                daemon=True).start()
            threading.Thread(
                target=self.consume,
                args=(storage_find_queue(self.slot), self.handle_find, 5),
                daemon=True).start()
        else:
            threading.Thread(
                target=self.consume,
                args=(storage_replicate_queue(self.slot), self.handle_replica_save, 50),
                daemon=True).start()
            threading.Thread(
                target=self.consume,
                args=(storage_control_queue(self.slot), self.handle_control, 5),
                daemon=True).start()

        threading.Thread(target=self.heartbeat_loop, daemon=True).start()
        print(f"Storage {self.slot} {self.role} ready", flush=True)
        try:
            while True: time.sleep(1)
        except KeyboardInterrupt:
            print(f"Storage {self.slot} {self.role} stopped")


if __name__ == '__main__':
    if len(sys.argv) < 3:
        print("Использование: python storage_worker.py <slot> <primary|replica>")
        sys.exit(1)
    StorageWorker(int(sys.argv[1]), sys.argv[2]).run()