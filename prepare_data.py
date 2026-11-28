"""Необов'язкове розпакування gzip для паралельного читання Spark."""
import argparse
import gzip
import shutil
from pathlib import Path

p = argparse.ArgumentParser()
p.add_argument('--data-dir', type=Path, default=Path(__file__).resolve().parent / 'imdb-data')
p.add_argument('--file', nargs='*', help='Наприклад title.akas title.basics')
a = p.parse_args()
files = [a.data_dir / (n + '.tsv.gz') for n in a.file] if a.file else sorted(a.data_dir.glob('*.tsv.gz'))
if not files:
    p.error('Не знайдено файлів .tsv.gz')
for source in files:
    target = source.with_suffix('')
    if target.exists():
        print(f'Пропуск: {target.name} вже існує')
        continue
    temp = target.with_suffix('.tsv.tmp')
    try:
        print(f'Розпакування {source.name} ...', flush=True)
        with gzip.open(source, 'rb') as inp, temp.open('wb') as out:
            shutil.copyfileobj(inp, out, length=4*1024*1024)
        temp.replace(target)
        print(f'Готово: {target.name}')
    except BaseException:
        temp.unlink(missing_ok=True)
        raise
