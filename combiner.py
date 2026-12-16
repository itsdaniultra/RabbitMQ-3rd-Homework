import sys
import os
import json

from utils import (
    QUEUE_STORAGE_RESPONSE, publish,
    storage_folder, manager_folder, combiner_file,
)


def main():
    storage_id = int(sys.argv[1])
    build_id = sys.argv[2] if len(sys.argv) > 2 else None

    folder = storage_folder(storage_id)
    merged = {}

    for fname in os.listdir(folder):
        if not fname.startswith('map_') or not fname.endswith('.json'):
            continue
        with open(os.path.join(folder, fname), encoding='utf-8') as f:
            partial = json.load(f)
        for word, entries in partial.items():
            if word not in merged:
                merged[word] = [set(), set()]
            for filename, sid in entries:
                merged[word][0].add(filename)
                merged[word][1].add(sid)

    output = {w: [sorted(fs), sorted(ss)] for w, (fs, ss) in merged.items()}

    os.makedirs(manager_folder(), exist_ok=True)
    with open(combiner_file(storage_id), 'w', encoding='utf-8') as f:
        json.dump(output, f)

    print(f"combiner s{storage_id}: {len(output)} words", flush=True)

    publish(QUEUE_STORAGE_RESPONSE, {
        'status': 'combine_done', 'storage_id': storage_id,
        'build_id': build_id})


if __name__ == '__main__':
    main()