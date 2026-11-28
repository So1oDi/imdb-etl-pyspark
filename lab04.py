"""ЛР №4. ETL-конвеєр IMDb на PySpark."""
import argparse
import sys
from pathlib import Path
from etl_core import SCHEMAS, create_spark, locate, read_data, register, write_data
from etl_queries import TASKS

ROOT = Path(__file__).resolve().parent


def main():
    parser = argparse.ArgumentParser(description='IMDb ETL (Spark SQL)')
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--check', action='store_true', help='Перевірка середовища та схем')
    mode.add_argument('--task', type=int, choices=range(1, 9))
    mode.add_argument('--all', action='store_true')
    parser.add_argument('--pause', action='store_true')
    parser.add_argument('--cores', type=int, default=4)
    parser.add_argument('--memory', default='5g')
    parser.add_argument('--preview', type=int, default=10)
    parser.add_argument('--portable-write', action='store_true', help='Потоковий запис TSV без Hadoop writer')
    parser.add_argument('--data-dir', type=Path, default=ROOT / 'imdb-data')
    parser.add_argument('--results-dir', type=Path, default=ROOT / 'imdb-results')
    args = parser.parse_args()
    if args.cores < 1 or args.preview < 1:
        parser.error('--cores та --preview повинні бути додатними')
    try:
        files = {name: locate(args.data_dir, name) for name in SCHEMAS}
    except FileNotFoundError as exc:
        print(exc, file=sys.stderr)
        return 1
    spark = create_spark(args.cores, args.memory, ROOT / 'spark-temp')
    spark.sparkContext.setLogLevel('ERROR')
    try:
        print(f'Apache Spark {spark.version} | Python {sys.version.split()[0]} | local[{args.cores}]', flush=True)
        if args.check:
            print('Тестовий DataFrame:')
            spark.sql("SELECT * FROM VALUES (1, 'IMDb'), (2, 'ETL'), (3, 'Spark') AS t(id, label)").show()
            for name, path in files.items():
                df = read_data(spark, args.data_dir, name)
                print(f'\n{path.name}: {path.stat().st_size / 1048576:.1f} MiB; стовпців: {len(df.columns)}')
                df.printSchema()
                # Зчитуємо один запис, а не скануємо всі мільйони рядків.
                df.show(1, truncate=24)
                if args.pause:
                    input('Enter — наступний файл...')
            # Перевірка реального запису на локальну файлову систему.
            write_data(spark.range(3), args.results_dir, 'test_write', args.portable_write)
            print('Перевірку завершено.')
            return 0
        for number in ([args.task] if args.task else range(1, 9)):
            title, output, names, query = TASKS[number]
            print('\n' + '=' * 70, flush=True)
            print(f'ЗАВДАННЯ {number}. {title}', flush=True)
            print('Extract: ' + ', '.join(names), flush=True)
            register(spark, args.data_dir, names)
            print('Transform: Spark SQL', flush=True)
            result = spark.sql(query)
            # Спочатку Load: знімок екрана показує лише успішно збережений результат.
            print('Load: запис повного результату...', flush=True)
            write_data(result, args.results_dir, output, args.portable_write)
            print('Візуалізація: перші рядки збереженого результату', flush=True)
            path = args.results_dir / (output + '.tsv' if args.portable_write else output)
            saved = (spark.read.option('header', True).option('sep', '\t')
                     .option('nullValue', r'\N').csv(path.resolve().as_uri()))
            # Порядок відновлюємо для ранжованих результатів, записаних у кілька part-файлів.
            from pyspark.sql import functions as F
            if number == 5:
                saved = saved.orderBy(F.col('adult_count').cast('long').desc(), 'region')
            elif number == 6:
                saved = saved.orderBy(F.col('series_rank').cast('int'))
            elif number == 7:
                saved = saved.orderBy(F.col('decade').cast('int').desc(), F.col('rank_in_decade').cast('int'))
            elif number == 8:
                saved = saved.orderBy('genre', F.col('rank_in_genre').cast('int'))
            saved.show(args.preview, truncate=40)
            print(f'Завдання {number}: виконано успішно.', flush=True)
            if args.pause:
                input('Зробіть скриншот. Enter — продовжити...')
        return 0
    finally:
        spark.stop()


if __name__ == '__main__':
    sys.exit(main())
