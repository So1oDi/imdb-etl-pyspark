"""Завантаження даних IMDb і збереження результатів ETL."""
import csv
import os
from pathlib import Path
from pyspark.sql import SparkSession, types as T

# Повні схеми семи офіційних TSV-файлів IMDb.
S, I, D = T.StringType(), T.IntegerType(), T.DoubleType()
SCHEMAS = {
    'title.akas': [('titleId', S), ('ordering', I), ('title', S), ('region', S), ('language', S), ('types', S), ('attributes', S), ('isOriginalTitle', I)],
    'title.basics': [('tconst', S), ('titleType', S), ('primaryTitle', S), ('originalTitle', S), ('isAdult', I), ('startYear', I), ('endYear', I), ('runtimeMinutes', I), ('genres', S)],
    'title.crew': [('tconst', S), ('directors', S), ('writers', S)],
    'title.episode': [('tconst', S), ('parentTconst', S), ('seasonNumber', I), ('episodeNumber', I)],
    'title.principals': [('tconst', S), ('ordering', I), ('nconst', S), ('category', S), ('job', S), ('characters', S)],
    'title.ratings': [('tconst', S), ('averageRating', D), ('numVotes', I)],
    'name.basics': [('nconst', S), ('primaryName', S), ('birthYear', I), ('deathYear', I), ('primaryProfession', S), ('knownForTitles', S)],
}
VIEWS = {name: name.replace('.', '_') for name in SCHEMAS}


def locate(data_dir, name):
    for suffix in ('.tsv', '.tsv.gz'):
        path = data_dir / (name + suffix)
        if path.is_file():
            return path
    raise FileNotFoundError(f'Не знайдено {name}.tsv.gz або {name}.tsv у {data_dir}')


def create_spark(cores, memory, scratch):
    scratch.mkdir(parents=True, exist_ok=True)
    os.environ.setdefault('SPARK_LOCAL_IP', '127.0.0.1')
    os.environ.setdefault('PYSPARK_SUBMIT_ARGS', f'--driver-memory {memory} pyspark-shell')
    return (SparkSession.builder.master(f'local[{cores}]')
            .appName('Lab04_IMDb_ETL')
            .config('spark.sql.shuffle.partitions', str(max(32, cores * 16)))
            .config('spark.sql.adaptive.enabled', 'true')
            .config('spark.sql.adaptive.coalescePartitions.enabled', 'false')
            .config('spark.local.dir', str(scratch.resolve()))
            .config('spark.ui.enabled', 'false')
            .config('spark.sql.autoBroadcastJoinThreshold', '10485760')
            .getOrCreate())


def read_data(spark, data_dir, name):
    schema = T.StructType([T.StructField(col, typ, True) for col, typ in SCHEMAS[name]])
    return (spark.read.schema(schema).option('header', True)
            .option('sep', '\t').option('nullValue', r'\N')
            .option('quote', '\u0000').option('encoding', 'UTF-8')
            .option('mode', 'FAILFAST').csv(locate(data_dir, name).resolve().as_uri()))


def register(spark, data_dir, names):
    for name in names:
        df = read_data(spark, data_dir, name)
        df.createOrReplaceTempView(VIEWS[name])
    # Одна оригінальна назва на один ідентифікатор: без множення рядків JOIN.
    if 'title.akas' in names:
        spark.sql('''SELECT titleId, MIN(title) AS aka_title FROM title_akas
                     WHERE isOriginalTitle = 1 AND title IS NOT NULL
                     GROUP BY titleId''').createOrReplaceTempView('original_titles')


def write_data(df, results_dir, task_name, portable=False):
    """За замовчуванням Spark TSV; альтернативний запис для Windows без winutils."""
    results_dir.mkdir(parents=True, exist_ok=True)
    if portable:
        target = results_dir / (task_name + '.tsv')
        temp = target.with_suffix('.tsv.tmp')
        # Потокове вивантаження без collect(); пам'ять залежить від розміру партиції.
        try:
            with temp.open('w', encoding='utf-8', newline='') as f:
                writer = csv.writer(f, delimiter='\t', lineterminator='\n')
                writer.writerow(df.columns)
                count = 0
                for row in df.toLocalIterator(prefetchPartitions=False):
                    writer.writerow([r'\N' if x is None else x for x in row])
                    count += 1
            temp.replace(target)
        except BaseException:
            temp.unlink(missing_ok=True)
            raise
        print(f'Записано рядків: {count:,}', flush=True)
    else:
        target = results_dir / task_name
        (df.write.mode('overwrite').option('header', True).option('sep', '\t')
         .option('nullValue', r'\N').csv(target.resolve().as_uri()))
    print(f'Результат збережено: {target}', flush=True)
