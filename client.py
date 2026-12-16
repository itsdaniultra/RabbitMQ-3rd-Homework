import subprocess
import sys
import time
import json
import uuid
import threading

from utils import (
    QUEUE_MANAGER_COMMANDS,
    all_queues,
    get_connection,
    declare_all_queues,
    publish,
)


# process helpers
def _find_pid_psutil(pattern):
    try:
        import psutil
    except ImportError:
        return None
    for p in psutil.process_iter(['pid', 'cmdline']):
        try:
            cmd = p.info.get('cmdline') or []
            if pattern in ' '.join(cmd):
                return p.info['pid']
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue
    return None


def _find_pid_powershell(pattern):
    ps = (
        "Get-CimInstance Win32_Process | "
        f"Where-Object {{ $_.CommandLine -like '*{pattern}*' }} | "
        "Select-Object -ExpandProperty ProcessId"
    )
    try:
        r = subprocess.run(
            ['powershell', '-NoProfile', '-Command', ps],
            capture_output=True, text=True, timeout=10)
        pids = [l.strip() for l in r.stdout.splitlines() if l.strip().isdigit()]
        return int(pids[0]) if pids else None
    except Exception:
        return None


def find_pid_by_pattern(pattern):
    pid = _find_pid_psutil(pattern)
    if pid is not None:
        return pid
    if sys.platform == 'win32':
        return _find_pid_powershell(pattern)


def find_all_pids_by_pattern(pattern):
    pids = []
    try:
        import psutil
    except ImportError:
        psutil = None
    if psutil is not None:
        for p in psutil.process_iter(['pid', 'cmdline']):
            try:
                cmd = p.info.get('cmdline') or []
                if pattern in ' '.join(cmd):
                    pids.append(p.info['pid'])
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                continue
    if not pids and sys.platform == 'win32':
        ps = (
            "Get-CimInstance Win32_Process | "
            f"Where-Object {{ $_.CommandLine -like '*{pattern}*' }} | "
            "Select-Object -ExpandProperty ProcessId"
        )
        try:
            r = subprocess.run(
                ['powershell', '-NoProfile', '-Command', ps],
                capture_output=True, text=True, timeout=10)
            pids = [int(l.strip()) for l in r.stdout.splitlines()
                    if l.strip().isdigit()]
        except Exception:
            pass
    return pids


def kill_pid(pid):
    try:
        import psutil
        psutil.Process(pid).kill()
        return True
    except ImportError:
        pass
    except Exception:
        return False

    if sys.platform == 'win32':
        try:
            subprocess.run(['taskkill', '/F', '/PID', str(pid)],
                           capture_output=True)
            return True
        except Exception:
            return False


def kill_all_worker_processes():
    killed = []
    for pat in ('etl_worker.py', 'storage_worker.py',
                'etl_worker ', 'storage_worker '):
        for pid in find_all_pids_by_pattern(pat):
            if kill_pid(pid):
                killed.append(pid)
    return killed


class Client:
    def __init__(self):
        self.running = True
        self.response_events = {}
        self.responses = {}
        self.client_queue = None
        self.listener_thread = None
        self.manager_processes = []

    def clear_queues(self):
        try:
            conn = get_connection(); ch = conn.channel()
            for q in all_queues():
                try:
                    ch.queue_delete(queue=q)
                except Exception as e:
                    print(f"Не удалось удалить '{q}': {e}")
            conn.close()
            print("Очереди удалены")
        except Exception as e:
            print(f"Не удалось подключиться к RabbitMQ: {e}")

    def start_listener(self):
        self.client_queue = f"client_responses_{uuid.uuid4().hex[:8]}"

        def listen():
            try:
                conn = get_connection(); ch = conn.channel()
                ch.queue_declare(queue=self.client_queue, durable=True)

                def callback(chan, method, props, body):
                    try:
                        data = json.loads(body)
                        rid = data.get('request_id')
                        if rid and rid in self.response_events:
                            self.responses[rid] = data
                            self.response_events[rid].set()
                        chan.basic_ack(delivery_tag=method.delivery_tag)
                    except Exception as e:
                        print(f"listener err: {e}")
                        try: chan.basic_ack(delivery_tag=method.delivery_tag)
                        except Exception: pass

                ch.basic_qos(prefetch_count=5)
                ch.basic_consume(queue=self.client_queue,
                                 on_message_callback=callback, auto_ack=False)
                print(f"Клиент слушает: {self.client_queue}")
                ch.start_consuming()
            except Exception as e:
                if self.running:
                    print(f"Listener упал: {e}")

        self.listener_thread = threading.Thread(target=listen, daemon=True)
        self.listener_thread.start()
        time.sleep(0.5)

    def send_command(self, command_dict, timeout=15, print_no_manager=True):
        request_id = uuid.uuid4().hex
        command_dict['request_id'] = request_id
        command_dict['reply_to'] = self.client_queue
        event = threading.Event()
        self.response_events[request_id] = event
        publish(QUEUE_MANAGER_COMMANDS, command_dict)
        start = time.time()
        while True:
            if event.wait(timeout=2):
                return self.responses.pop(request_id, None)
            elapsed = time.time() - start
            if elapsed >= timeout:
                if print_no_manager:
                    print("No manager")
                else:
                    print("Timeout")
                self.response_events.pop(request_id, None)
                return None
            print(f"   ... ({int(elapsed)}s)", flush=True)


    def start_system(self, storages_k=3, spare_managers=2):
        if self.manager_processes:
            print("Система уже запущена")
            return
        stale = kill_all_worker_processes()
        if stale:
            print(f"Очищено {len(stale)} осиротевших воркеров с прошлой сессии")
            time.sleep(0.5)

        total_managers = spare_managers + 1
        print(f"Запуск: {total_managers} менеджеров, {storages_k} хранителей...")
        for mid in range(total_managers):
            p = subprocess.Popen(
                [sys.executable, 'manager.py', str(mid),
                 str(total_managers), str(storages_k)])
            self.manager_processes.append(p)
        time.sleep(4)
        response = self.send_command({'command': 'start'}, timeout=30)
        if response and response.get('status') == 'ready':
            print("System ready!")
        else:
            print(f"Не удалось: {response}")

    def kill_primary(self, slot):
        pattern = f'storage_worker.py {slot} primary'
        pids = find_all_pids_by_pattern(pattern)
        if not pids:
            print(f"Primary {slot} не найден")
            return
        for pid in pids:
            if kill_pid(pid):
                print(f"Убит primary {slot} (PID {pid})")
            else:
                print(f"Не удалось убить primary {slot} (PID {pid})")

    def kill_manager(self, mid):
        if not self.manager_processes:
            print("Менеджеры не запущены")
            return
        if mid >= len(self.manager_processes):
            print(f"Нет менеджера {mid}")
            return
        p = self.manager_processes[mid]
        if p.poll() is not None:
            print(f"Менеджер {mid} уже мёртв")
            return
        try:
            p.kill()
            print(f"Убит manager {mid} (PID {p.pid})")
        except Exception as e:
            print(f"kill err: {e}")


    # commands
    def load_data(self, folder, mode):
        print(f"Загрузка '{folder}' ({mode})...")
        r = self.send_command({'command': 'load', 'folder': folder,
                               'mode': mode})
        if r and r.get('status') == 'loaded':
            print(f"Загружено файлов: {r.get('files_count', 0)}")
        elif r:
            print(f"Ошибка: {r}")

    def find_word(self, word, storage_id=None):
        if storage_id is not None:
            print(f"Поиск '{word}' в хранителе {storage_id}...")
        else:
            print(f"Поиск '{word}'...")
        cmd = {'command': 'find', 'word': word}
        if storage_id is not None:
            cmd['storage_id'] = storage_id
        r = self.send_command(cmd, timeout=15)
        if not r: return
        st = r.get('status')
        if st == 'empty_storage':
            print("Хранилища пусты.")
        elif st == 'find_results':
            results = r.get('results', [])
            if not results:
                print("Ничего не найдено.")
                return
            print(f"\nНайдено {len(results)} заголовков:\n" + "-"*70)
            for title, filename, sid in results:
                print(f"Файл: {filename} | Хранитель: {sid}")
                print(f"   {title}")
                print("-"*70)
            print(f"\nНайдено {len(results)} заголовков:\n" + "-"*70)
        else:
            print(f"Ошибка: {r}")

    def build_index(self, n_mappers=2):
        print(f"Построение индекса ({n_mappers} мапперов на хранитель)...")
        r = self.send_command({'command': 'build_index',
                               'n_mappers': n_mappers},
                              timeout=180)
        if r and r.get('status') == 'index_built':
            print(f"Индекс построен: {r.get('words', 0)} слов")
        elif r:
            print(f"Ошибка: {r}")

    def print_index(self, word):
        r = self.send_command({'command': 'print_index', 'word': word},
                              timeout=10)
        if not r:
            return
        st = r.get('status')
        if st == 'index_empty':
            print("Индекс пуст. Сначала выполните 'build index'.")
        elif st == 'index_entry':
            entry = r.get('entry')
            if entry is None:
                print(f"Слово '{word}' отсутствует в индексе.")
            else:
                fnames, sids = entry
                print(f"\n'{word}': {len(fnames)} документов, "
                      f"хранители {sids}")
                for fn in fnames:
                    print(f"  - {fn}")
                print()
        else:
            print(f"Ошибка: {r}")

    def purge(self):
        print("Очистка...")
        r = self.send_command({'command': 'purge'})
        if r and r.get('status') == 'purged':
            print("Очищено!")

    def stop(self):
        for p in self.manager_processes:
            try:
                p.terminate(); p.wait(timeout=3)
            except Exception:
                try: p.kill()
                except Exception: pass
        self.manager_processes.clear()
        time.sleep(0.5)
        killed = kill_all_worker_processes()
        if killed:
            print(f"Убито осиротевших воркеров: {len(killed)}")


    # main loop
    def run(self):
        print("="*60)
        print("Reuters ETL System")
        print("="*60)
        print("start [k] [spares] | load folder d|h | find word [sid] | purge")
        print("build index [n] | print index word")
        print("kill primary <slot> | kill manager [mid] | exit")
        print("="*60)

        self.clear_queues()

        conn = get_connection(); ch = conn.channel()
        declare_all_queues(ch)
        conn.close()
        self.start_listener()

        while self.running:
            try:
                cmd = input("\n> ").strip()
                if not cmd: continue
                parts = cmd.split()
                c = parts[0].lower()

                if c == 'start':
                    k = int(parts[1]) if len(parts) > 1 else 3
                    spares = int(parts[2]) if len(parts) > 2 else 2
                    self.start_system(k, spares)
                elif c == 'load':
                    if not self.manager_processes:
                        print("Запустите систему"); continue
                    if len(parts) < 3 or parts[2] not in ('d','h'):
                        print("Использование: load folder d|h"); continue
                    self.load_data(parts[1], parts[2])
                elif c == 'find':
                    if not self.manager_processes:
                        print("Запустите систему"); continue
                    if len(parts) < 2:
                        print("Использование: find <word> [storage_id]")
                        continue
                    storage_id = None
                    if len(parts) >= 3 and parts[-1].isdigit():
                        storage_id = int(parts[-1])
                        word = ' '.join(parts[1:-1])
                    else:
                        word = ' '.join(parts[1:])
                    self.find_word(word, storage_id=storage_id)
                elif c == 'build':
                    if not self.manager_processes:
                        print("Запустите систему"); continue
                    if len(parts) < 2 or parts[1].lower() != 'index':
                        print("Использование: build index [n_mappers]")
                        continue
                    n = int(parts[2]) if len(parts) > 2 else 2
                    self.build_index(n)
                elif c == 'print':
                    if not self.manager_processes:
                        print("Запустите систему"); continue
                    if len(parts) < 3 or parts[1].lower() != 'index':
                        print("Использование: print index <word>")
                        continue
                    self.print_index(' '.join(parts[2:]).lower())
                elif c == 'purge':
                    if not self.manager_processes:
                        print("Запустите систему"); continue
                    self.purge()
                elif c == 'kill':
                    if not self.manager_processes:
                        print("Нечего убивать, запустите систему")
                        continue
                    if len(parts) > 2 and parts[1] == 'primary':
                        self.kill_primary(int(parts[2]))
                    elif len(parts) > 2 and parts[1] == 'manager':
                        self.kill_manager(int(parts[2]))
                    else:
                        print("Использование: kill primary <slot> | "
                              "kill manager [mid]")
                elif c == 'exit':
                    self.stop(); self.running = False
                    print("До свидания!")
                else:
                    print(f"Неизвестная команда: {c}")
            except KeyboardInterrupt:
                self.stop(); self.running = False
                print("\nДо свидания!")
            except Exception as e:
                print(f"Ошибка: {e}")


if __name__ == '__main__':
    Client().run()