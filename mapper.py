import sys
import os
import json
import re

from utils import (
    QUEUE_STORAGE_RESPONSE, publish,
    storage_folder, storage_data_file, storage_map_file,
)


def tokenize(text):
    return re.findall(r'[a-z0-9]+', text.lower())


def main():
    storage_id = int(sys.argv[1])
    mapper_idx = int(sys.argv[2])
    n_mappers = int(sys.argv[3])
    build_id = sys.argv[4] if len(sys.argv) > 4 else None

    os.makedirs(storage_folder(storage_id), exist_ok=True)

    data_path = storage_data_file(storage_id)
    if os.path.exists(data_path):
        with open(data_path, encoding='utf-8') as f:
            titles = json.load(f) 
    else:
        titles = []

    # indices j, j+n, j+2n, ...
    my_slice = titles[mapper_idx::n_mappers]

    index = {}
    for entry in my_slice:
        title, filename = entry
        for word in set(tokenize(title)):
            index.setdefault(word, []).append([filename, storage_id])

    with open(storage_map_file(storage_id, mapper_idx), 'w', encoding='utf-8') as f:
        json.dump(index, f)

    print(f"mapper s{storage_id} m{mapper_idx}/{n_mappers}: "
          f"{len(my_slice)} titles -> {len(index)} words", flush=True)

    publish(QUEUE_STORAGE_RESPONSE, {
        'status': 'map_done', 'storage_id': storage_id,
        'mapper_idx': mapper_idx, 'build_id': build_id})


if __name__ == '__main__':
    main()