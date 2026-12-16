import sys
import subprocess
import json
import time
import threading
import os
import uuid

from utils import (
    QUEUE_MANAGER_COMMANDS,
    QUEUE_STORAGE_RESPONSE,
    QUEUE_STORAGE_HEARTBEAT,
    storage_save_queue,
    storage_find_queue,
    storage_control_queue,
    etl_task_queue,
    manager_election_queue,
    get_connection,
    declare_all_queues,
    publish,
    get_sgm_files,
    storage_folder,
    manager_folder,
    index_file,
)


ELECTION_TIMEOUT          = 2.0
COORDINATOR_TIMEOUT       = 4.0
RETRY_DELAY               = 1.0
MAX_ELECTION_ATTEMPTS     = 3
LEADER_TIMEOUT            = 4.0
LEADER_GRACE              = 1.5
PRIMARY_HEARTBEAT_TIMEOUT = 6.0
RESPONSE_PREFETCH         = 500


class Manager:
    def __init__(self, mid, total_managers, k):
        self.mid = mid
        self.total = total_managers
        self.k = k

        self.is_leader = False
        self.leader_id = None
        self.last_leader_hb = time.time()
        self.got_ok = False
        self.ok_event = threading.Event()
        self.coord_event = threading.Event()
        self.term_id = 0

        self.etl_processes = []
        self.storage_processes = []
        self.workers_started = False

        self.pending_loads   = {}
        self.pending_finds   = {}
        self.pending_purges  = {}
        self.pending_builds  = {}
        self.taken_over      = set()
        self.unacked_tags    = {}
        self.index           = {}

        self._last_primary_hb = {}

        self.state_lock = threading.Lock()
        self.election_lock = threading.Lock()
        self.running = True

        print(f"Manager {mid}/{total_managers-1} started (k storages={k})",
              flush=True)


    def _send_control(self, ch, target, payload):
        ch.basic_publish(exchange='',
                         routing_key=manager_election_queue(target),
                         body=json.dumps(payload), properties=None)

    def _broadcast(self, payload):
        if not self.is_leader:
            return
        try:
            conn = get_connection(); ch = conn.channel()
            for t in range(self.total):
                if t == self.mid: continue
                try: self._send_control(ch, t, payload)
                except Exception: pass
            conn.close()
        except Exception: pass


    def _mark_leader(self):
        with self.state_lock:
            if self.is_leader:
                return False
            if self.leader_id is not None and self.leader_id != self.mid:
                return False
            self.is_leader = True
            self.leader_id = self.mid
            self.term_id += 1

            now = time.time()
            for i in range(self.k):
                if i not in self.taken_over:
                    self._last_primary_hb.setdefault(i, now)

            print(f"M{self.mid}: marked leader (term={self.term_id})",
                  flush=True)
            self._try_load_index()
            return True

    def _try_load_index(self):
        path = index_file()
        if os.path.exists(path):
            try:
                with open(path, encoding='utf-8') as f:
                    self.index = json.load(f)
                print(f"M{self.mid}: loaded index ({len(self.index)} words)",
                      flush=True)
            except Exception as e:
                print(f"index load err: {e}", flush=True)

    def _broadcast_coordinator(self):
        try:
            conn = get_connection(); ch = conn.channel()
            for t in range(self.total):
                if t == self.mid: continue
                try:
                    self._send_control(ch, t, {'type': 'COORDINATOR',
                                               'from': self.mid})
                except Exception: pass
            conn.close()
        except Exception as e:
            print(f"broadcast_coordinator err: {e}", flush=True)

    def _announce_leader(self):
        print(f"*** Manager {self.mid}: I AM THE LEADER "
              f"(term={self.term_id}) ***", flush=True)
        self._broadcast_coordinator()
        term = self.term_id
        threading.Thread(target=self._delayed_start_consumers,
                         args=(term,), daemon=True).start()

    def _delayed_start_consumers(self, term):
        time.sleep(LEADER_GRACE)
        with self.state_lock:
            if not self.is_leader or self.term_id != term:
                print(f"M{self.mid}: dethroned during grace "
                      f"(term={term}), skip consumers", flush=True)
                return
        self._start_leader_consumers(term)

    def _start_leader_consumers(self, term):
        now = time.time()
        for i in range(self.k):
            self._last_primary_hb.setdefault(i, now)

        def worker(queue, cb, pf):
            def body():
                try:
                    conn = get_connection(); ch = conn.channel()
                    ch.queue_declare(queue=queue, durable=True)
                    ch.basic_qos(prefetch_count=pf)
                    ch.basic_consume(queue=queue, on_message_callback=cb,
                                     auto_ack=False)
                    print(f"Manager {self.mid} leader consuming: {queue} "
                          f"(term={term})", flush=True)
                    while (self.running and self.is_leader
                           and self.term_id == term):
                        conn.process_data_events(time_limit=0.5)
                    try: ch.stop_consuming()
                    except Exception: pass
                    try: conn.close()
                    except Exception: pass
                    print(f"Manager {self.mid} leader stopped: {queue} "
                          f"(term={term})", flush=True)
                except Exception as e:
                    print(f"consume({queue}) err: {e}", flush=True)
            threading.Thread(target=body, daemon=True).start()

        worker(QUEUE_MANAGER_COMMANDS, self.handle_commands, 1)
        worker(QUEUE_STORAGE_RESPONSE, self.handle_storage_response,
               RESPONSE_PREFETCH)
        worker(QUEUE_STORAGE_HEARTBEAT, self.handle_heartbeat, 200)

    def start_election(self):
        if not self.election_lock.acquire(blocking=False):
            return
        try:
            for attempt in range(MAX_ELECTION_ATTEMPTS):
                with self.state_lock:
                    if self.is_leader: return
                    if self.leader_id is not None: return
                    self.got_ok = False
                    self.ok_event.clear()
                    self.coord_event.clear()
                print(f"M{self.mid} attempt {attempt}: sending ELECTION",
                      flush=True)

                try:
                    conn = get_connection(); ch = conn.channel()
                    for t in range(self.mid + 1, self.total):
                        try:
                            self._send_control(ch, t, {'type': 'ELECTION',
                                                       'from': self.mid})
                        except Exception: pass
                    conn.close()
                except Exception: pass

                self.ok_event.wait(ELECTION_TIMEOUT)

                with self.state_lock:
                    if self.is_leader: return
                    if self.leader_id is not None: return
                    got_ok = self.got_ok or self.ok_event.is_set()

                if not got_ok:
                    if self._mark_leader():
                        self._announce_leader()
                    return

                print(f"M{self.mid} attempt {attempt}: got OK, "
                      f"waiting COORDINATOR", flush=True)
                self.coord_event.wait(COORDINATOR_TIMEOUT)

                with self.state_lock:
                    if self.is_leader: return
                    if self.leader_id is not None: return

            print(f"Manager {self.mid}: retries exhausted, forcing leader",
                  flush=True)
            if self._mark_leader():
                self._announce_leader()
        finally:
            self.election_lock.release()


    # election messages
    def handle_election_msg(self, ch, method, props, body):
        try:
            data = json.loads(body)
            t = data.get('type'); frm = data.get('from')

            if t == 'ELECTION':
                with self.state_lock:
                    i_am_leader = self.is_leader
                if i_am_leader:
                    self._send_control(ch, frm, {'type': 'COORDINATOR',
                                                'from': self.mid})
                else:
                    self._send_control(ch, frm, {'type': 'OK',
                                                'from': self.mid})
                    threading.Thread(target=self.start_election,
                                     daemon=True).start()
                ch.basic_ack(delivery_tag=method.delivery_tag); return

            if t == 'OK':
                print(f"M{self.mid}: got OK from {frm}", flush=True)
                self.got_ok = True
                self.ok_event.set()
                ch.basic_ack(delivery_tag=method.delivery_tag); return

            if t == 'COORDINATOR':
                with self.state_lock:
                    my_best = (self.leader_id
                               if self.leader_id is not None else -1)
                    if self.is_leader and self.mid > my_best:
                        my_best = self.mid
                    if frm < my_best:
                        print(f"M{self.mid}: ignoring COORDINATOR from {frm} "
                              f"(my_best={my_best})", flush=True)
                        ch.basic_ack(delivery_tag=method.delivery_tag)
                        return
                    if self.is_leader and frm > self.mid:
                        print(f"M{self.mid}: yielding to higher leader {frm}",
                              flush=True)
                    self.is_leader = False
                    self.leader_id = frm
                self.last_leader_hb = time.time()
                self.coord_event.set()
                self.ok_event.set()
                print(f"Manager {self.mid}: leader is {frm}", flush=True)
                ch.basic_ack(delivery_tag=method.delivery_tag); return

            if t == 'LEADER_HB':
                self.last_leader_hb = time.time()
                if data.get('workers_started'):
                    self.workers_started = True
                ch.basic_ack(delivery_tag=method.delivery_tag); return

            if t == 'STATE_WORKERS_STARTED':
                self.workers_started = True
            elif t == 'STATE_LOAD_ADD':   self.pending_loads[data['key']] = data['value']
            elif t == 'STATE_LOAD_DEL':   self.pending_loads.pop(data['key'], None)
            elif t == 'STATE_FIND_ADD':   self.pending_finds[data['key']] = data['value']
            elif t == 'STATE_FIND_DEL':   self.pending_finds.pop(data['key'], None)
            elif t == 'STATE_PURGE_ADD':  self.pending_purges[data['key']] = data['value']
            elif t == 'STATE_PURGE_DEL':  self.pending_purges.pop(data['key'], None)
            elif t == 'STATE_TAKEOVER':   self.taken_over.add(data['slot'])
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as e:
            print(f"election msg err: {e}", flush=True)
            try: ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception: pass

    def election_consume(self):
        try:
            conn = get_connection(); ch = conn.channel()
            ch.queue_declare(queue=manager_election_queue(self.mid),
                             durable=True)
            ch.basic_qos(prefetch_count=50)
            ch.basic_consume(queue=manager_election_queue(self.mid),
                             on_message_callback=self.handle_election_msg,
                             auto_ack=False)
            print(f"Manager {self.mid} election-consumer ready", flush=True)
            ch.start_consuming()
        except Exception as e:
            print(f"election_consume err: {e}", flush=True)

    def leader_heartbeat_loop(self):
        while self.running:
            if self.is_leader:
                try:
                    conn = get_connection(); ch = conn.channel()
                    for t in range(self.total):
                        if t == self.mid: continue
                        try:
                            self._send_control(ch, t, {
                                'type': 'LEADER_HB',
                                'from': self.mid,
                                'workers_started': self.workers_started,
                            })
                        except Exception: pass
                    conn.close()
                except Exception: pass
            time.sleep(1.0)

    def leader_watchdog(self):
        while self.running:
            time.sleep(1.0)
            if self.is_leader: continue
            if time.time() - self.last_leader_hb > LEADER_TIMEOUT:
                if self.election_lock.locked(): continue
                with self.state_lock:
                    self.leader_id = None
                print(f"Manager {self.mid}: leader timeout -> election",
                      flush=True)
                self.last_leader_hb = time.time()
                threading.Thread(target=self.start_election,
                                 daemon=True).start()


    # heartbeat / storage watchdog
    def handle_heartbeat(self, ch, method, props, body):
        if not self.is_leader:
            try: ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
            except Exception: pass
            return
        try:
            data = json.loads(body)
            if data.get('role') == 'primary':
                slot = data['slot']
                self._last_primary_hb[slot] = time.time()
                if not self.workers_started:
                    print(f"Manager {self.mid}: heartbeat from primary "
                          f"{slot} — enabling storage watchdog", flush=True)
                    self.workers_started = True
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as e:
            print(f"heartbeat err: {e}", flush=True)
            try: ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception: pass

    def storage_watchdog(self):
        while self.running:
            time.sleep(2.0)
            if not self.is_leader: continue
            if not self.workers_started: continue
            now = time.time()
            for slot in range(self.k):
                if slot in self.taken_over: continue
                last = self._last_primary_hb.get(slot)
                if last is None:
                    self._last_primary_hb[slot] = now
                    continue
                if now - last > PRIMARY_HEARTBEAT_TIMEOUT:
                    print(f"Manager {self.mid}: primary {slot} dead "
                          f"-> takeover (last_hb={now-last:.1f}s ago)",
                          flush=True)
                    try:
                        publish(storage_control_queue(slot),
                                {'command': 'takeover', 'slot': slot})
                    except Exception as e:
                        print(f"  takeover publish err: {e}", flush=True)
                    self.taken_over.add(slot)
                    self._broadcast({'type': 'STATE_TAKEOVER',
                                     'slot': slot})

    # workers
    def start_workers(self):
        if self.workers_started: return
        print(f"Starting {self.k} ETL + {self.k} primary + "
              f"{self.k} replica...", flush=True)
        for i in range(self.k):
            etl = subprocess.Popen([sys.executable, 'etl_worker.py',
                                    str(i), str(self.k)])
            pri = subprocess.Popen([sys.executable, 'storage_worker.py',
                                    str(i), 'primary'])
            rep = subprocess.Popen([sys.executable, 'storage_worker.py',
                                    str(i), 'replica'])
            self.etl_processes.append(etl)
            self.storage_processes.append(pri)
            self.storage_processes.append(rep)
            print(f"  ETL{i}={etl.pid} primary{i}={pri.pid} "
                  f"replica{i}={rep.pid}")

        now = time.time()
        for i in range(self.k):
            self._last_primary_hb[i] = now
        self.workers_started = True
        self._broadcast({'type': 'STATE_WORKERS_STARTED'})
        time.sleep(3)

    # load / find / purge
    def load_data(self, folder, mode, reply_to, request_id):
        files = get_sgm_files(folder)
        if not files:
            publish(reply_to, {'request_id': request_id, 'status': 'error',
                               'message': 'Нет .sgm файлов'})
            return
        print(f"Load {len(files)} files, mode={mode}", flush=True)
        expected = 0
        batches = []
        if mode == 'd':
            for i in range(self.k):
                b = files[i::self.k]
                batches.append((i, b))
                if b: expected += 1
        elif mode == 'h':
            for i in range(self.k):
                batches.append((i, files))
            expected = self.k
        else:
            publish(reply_to, {'request_id': request_id, 'status': 'error',
                               'message': f'Неизвестный режим: {mode}'})
            return

        info = {'expected': expected, 'reply_to': reply_to,
                'files_count': len(files)}
        self.pending_loads[request_id] = info
        self._broadcast({'type': 'STATE_LOAD_ADD',
                         'key': request_id, 'value': info})

        for i, batch in batches:
            if not batch: continue
            publish(etl_task_queue(i), {'etl_id': i, 'files': batch,
                                        'mode': mode, 'k': self.k,
                                        'load_id': request_id})

    def find_word(self, word, reply_to, request_id):
        info = {'results': [], 'expected': self.k, 'reply_to': reply_to,
                'word': word, 'total_titles': 0}
        self.pending_finds[request_id] = info
        self._broadcast({'type': 'STATE_FIND_ADD',
                         'key': request_id, 'value': info})
        for i in range(self.k):
            publish(storage_find_queue(i), {'request_id': request_id,
                                            'storage_id': i, 'word': word})

    def find_word_in_storage(self, word, storage_id, reply_to, request_id):
        info = {'results': [], 'expected': 1, 'reply_to': reply_to,
                'word': word, 'total_titles': 0}
        self.pending_finds[request_id] = info
        self._broadcast({'type': 'STATE_FIND_ADD',
                         'key': request_id, 'value': info})
        publish(storage_find_queue(storage_id),
                {'request_id': request_id, 'storage_id': storage_id,
                 'word': word})

    def purge(self, reply_to, request_id):
        purge_id = f"purge_{request_id}"
        info = {'expected': self.k, 'reply_to': reply_to,
                'client_request_id': request_id}
        self.pending_purges[purge_id] = info
        self._broadcast({'type': 'STATE_PURGE_ADD',
                         'key': purge_id, 'value': info})
        for i in range(self.k):
            publish(storage_save_queue(i), {'command': 'purge',
                                            'storage_id': i,
                                            'request_id': purge_id})

    # MapReduce build index
    def build_index(self, reply_to, request_id, n_mappers=2):
        if not self.workers_started:
            publish(reply_to, {'request_id': request_id, 'status': 'error',
                               'message': 'system not started'})
            return
        if self.pending_builds:
            publish(reply_to, {'request_id': request_id, 'status': 'error',
                               'message': 'build already in progress'})
            return

        # clean prior intermediate files
        for i in range(self.k):
            folder = storage_folder(i)
            os.makedirs(folder, exist_ok=True)
            for fn in os.listdir(folder):
                if fn.startswith('map_'):
                    try: os.remove(os.path.join(folder, fn))
                    except OSError: pass
        os.makedirs(manager_folder(), exist_ok=True)
        for fn in os.listdir(manager_folder()):
            if fn.startswith('combiner_'):
                try: os.remove(os.path.join(manager_folder(), fn))
                except OSError: pass

        build_id = uuid.uuid4().hex
        self.pending_builds[build_id] = {
            'phase': 'dump', 'expected': self.k,
            'reply_to': reply_to, 'client_rid': request_id,
            'n_mappers': n_mappers,
        }
        print(f"build_index {build_id[:8]}: phase=dump, k={self.k}",
              flush=True)
        for i in range(self.k):
            publish(storage_save_queue(i), {
                'command': 'dump', 'storage_id': i, 'build_id': build_id})

    def _handle_build_phase(self, data):
        build_id = data.get('build_id')
        b = self.pending_builds.get(build_id)
        if b is None:
            return
        b['expected'] -= 1
        if b['expected'] > 0:
            return
        if b['phase'] == 'dump':
            b['phase'] = 'map'
            b['expected'] = self.k * b['n_mappers']
            threading.Thread(target=self._spawn_mappers,
                             args=(build_id,), daemon=True).start()
        elif b['phase'] == 'map':
            b['phase'] = 'combine'
            b['expected'] = self.k
            threading.Thread(target=self._spawn_combiners,
                             args=(build_id,), daemon=True).start()
        elif b['phase'] == 'combine':
            b['phase'] = 'reduce'
            threading.Thread(target=self._run_reducer,
                             args=(build_id,), daemon=True).start()

    def _spawn_mappers(self, build_id):
        b = self.pending_builds.get(build_id)
        if not b:
            return
        n = b['n_mappers']
        print(f"build {build_id[:8]}: spawning {self.k * n} mappers",
              flush=True)
        for i in range(self.k):
            for j in range(n):
                subprocess.Popen([sys.executable, 'mapper.py',
                                  str(i), str(j), str(n), build_id])

    def _spawn_combiners(self, build_id):
        print(f"build {build_id[:8]}: spawning {self.k} combiners",
              flush=True)
        for i in range(self.k):
            subprocess.Popen([sys.executable, 'combiner.py',
                              str(i), build_id])

    def _run_reducer(self, build_id):
        b = self.pending_builds.get(build_id)
        if not b:
            return
        merged = {}
        folder = manager_folder()
        for fn in os.listdir(folder):
            if not fn.startswith('combiner_') or not fn.endswith('.json'):
                continue
            with open(os.path.join(folder, fn), encoding='utf-8') as f:
                partial = json.load(f)
            for word, (fnames, sids) in partial.items():
                if word not in merged:
                    merged[word] = [set(), set()]
                merged[word][0].update(fnames)
                merged[word][1].update(sids)

        self.index = {w: [sorted(fs), sorted(ss)]
                      for w, (fs, ss) in merged.items()}
        with open(index_file(), 'w', encoding='utf-8') as f:
            json.dump(self.index, f)

        self.pending_builds.pop(build_id, None)
        print(f"build {build_id[:8]}: index built "
              f"({len(self.index)} words)", flush=True)
        publish(b['reply_to'], {'request_id': b['client_rid'],
                                'status': 'index_built',
                                'words': len(self.index)})

    # leader consumers
    def handle_commands(self, ch, method, props, body):
        if not self.is_leader:
            try: ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
            except Exception: pass
            return
        try:
            data = json.loads(body)
            cmd = data.get('command')
            reply_to = data.get('reply_to')
            rid = data.get('request_id')
            print(f"Command: {cmd}", flush=True)
            if cmd == 'start':
                self.start_workers()
                publish(reply_to, {'request_id': rid, 'status': 'ready'})
            elif cmd == 'load':
                self.load_data(data['folder'], data['mode'], reply_to, rid)
            elif cmd == 'find':
                if data.get('storage_id') is not None:
                    self.find_word_in_storage(data['word'],
                                              int(data['storage_id']),
                                              reply_to, rid)
                else:
                    self.find_word(data['word'], reply_to, rid)
            elif cmd == 'purge':
                self.purge(reply_to, rid)
            elif cmd == 'build_index':
                self.build_index(reply_to, rid,
                                 int(data.get('n_mappers', 2)))
            elif cmd == 'print_index':
                word = data.get('word', '').lower()
                if not self.index:
                    publish(reply_to, {'request_id': rid,
                                       'status': 'index_empty'})
                elif word in self.index:
                    publish(reply_to, {'request_id': rid,
                                       'status': 'index_entry',
                                       'entry': self.index[word]})
                else:
                    publish(reply_to, {'request_id': rid,
                                       'status': 'index_entry',
                                       'entry': None})
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as e:
            print(f"handle_commands: {e}", flush=True)
            try: ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception: pass

    def handle_storage_response(self, ch, method, props, body):
        if not self.is_leader:
            try: ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
            except Exception: pass
            return
        try:
            data = json.loads(body)
            rid = data.get('request_id')
            status = data.get('status')

            # build phase messages
            if status in ('dump_done', 'map_done', 'combine_done'):
                self._handle_build_phase(data)
                ch.basic_ack(delivery_tag=method.delivery_tag)
                return

            if status == 'etl_done':
                load_id = data.get('load_id')
                if load_id not in self.pending_loads:
                    ch.basic_ack(delivery_tag=method.delivery_tag); return
                p = self.pending_loads[load_id]
                p['expected'] -= 1
                if p['expected'] > 0:
                    self.unacked_tags.setdefault(load_id, []).append(
                        method.delivery_tag)
                    return
                reply_to = p['reply_to']; files_count = p['files_count']
                self.pending_loads.pop(load_id, None)
                self._broadcast({'type': 'STATE_LOAD_DEL', 'key': load_id})
                publish(reply_to, {'request_id': load_id, 'status': 'loaded',
                                   'files_count': files_count})
                for t in self.unacked_tags.pop(load_id, []):
                    try: ch.basic_ack(t)
                    except Exception: pass
                ch.basic_ack(delivery_tag=method.delivery_tag); return

            if status == 'purged':
                if rid not in self.pending_purges:
                    ch.basic_ack(delivery_tag=method.delivery_tag); return
                p = self.pending_purges[rid]
                p['expected'] -= 1
                if p['expected'] > 0:
                    self.unacked_tags.setdefault(rid, []).append(
                        method.delivery_tag)
                    return
                reply_to = p['reply_to']; client_rid = p['client_request_id']
                self.pending_purges.pop(rid, None)
                self._broadcast({'type': 'STATE_PURGE_DEL', 'key': rid})
                publish(reply_to, {'request_id': client_rid,
                                   'status': 'purged'})
                for t in self.unacked_tags.pop(rid, []):
                    try: ch.basic_ack(t)
                    except Exception: pass
                ch.basic_ack(delivery_tag=method.delivery_tag); return

            if rid not in self.pending_finds:
                ch.basic_ack(delivery_tag=method.delivery_tag); return
            p = self.pending_finds[rid]
            p['results'].extend(data.get('results', []))
            p['total_titles'] += data.get('titles_count', 0)
            p['expected'] -= 1
            if p['expected'] > 0:
                self.unacked_tags.setdefault(rid, []).append(
                    method.delivery_tag)
                return

            reply_to = p['reply_to']
            if p['total_titles'] == 0:
                payload = {'request_id': rid, 'status': 'empty_storage'}
            else:
                payload = {'request_id': rid, 'status': 'find_results',
                           'results': p['results']}
            self.pending_finds.pop(rid, None)
            self._broadcast({'type': 'STATE_FIND_DEL', 'key': rid})
            publish(reply_to, payload)
            for t in self.unacked_tags.pop(rid, []):
                try: ch.basic_ack(t)
                except Exception: pass
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as e:
            print(f"handle_storage_response: {e}", flush=True)
            try: ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception: pass

    # main
    def run(self):
        conn = get_connection(); ch = conn.channel()
        declare_all_queues(ch, k=max(self.k, 1),
                           total_managers=self.total)
        conn.close()

        threading.Thread(target=self.election_consume, daemon=True).start()
        threading.Thread(target=self.leader_heartbeat_loop,
                         daemon=True).start()
        threading.Thread(target=self.leader_watchdog, daemon=True).start()
        threading.Thread(target=self.storage_watchdog, daemon=True).start()

        time.sleep(1.0)
        print(f"Manager {self.mid}: start initial election", flush=True)
        threading.Thread(target=self.start_election, daemon=True).start()

        try:
            while True: time.sleep(1)
        except KeyboardInterrupt:
            self.running = False
            print(f"\nManager {self.mid} stopping workers...")
            for p in self.etl_processes + self.storage_processes:
                try: p.terminate()
                except Exception: pass


if __name__ == '__main__':
    if len(sys.argv) < 4:
        print("Использование: python manager.py <mid> <total_managers> <k_storages>")
        sys.exit(1)
    Manager(int(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])).run()