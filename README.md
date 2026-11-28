# Лабораторна робота №4 — IMDb ETL

Apache Spark / PySpark 3.5.7, Spark SQL, Java 17. Вісім завдань методичних вказівок.

## Дані та запуск

1. Завантажити сім файлів із https://datasets.imdbws.com/ (title.akas, title.basics, title.crew, title.episode, title.principals, title.ratings, name.basics; розширення `.tsv.gz`). Помістити їх у `imdb-data/` без перейменування. Дані не включаються до Git.
2. `python -m pip install -r requirements.txt`
3. `python lab04.py --check --pause` — тест Spark, схеми, приклади з усіх 7 таблиць і пробний запис.
4. `python lab04.py --task 1` — окреме завдання. Замість 1 можна вказати 2–8. `python lab04.py --all --pause` — усі завдання з паузами.
5. Якщо Hadoop на Windows не може записати TSV (помилка NativeIO, winutils), повторити команду з `--portable-write`. Цей режим виконує ті самі Spark SQL-трансформації та потоково записує повні результати через Python, без `collect()`.

За замовчуванням 4 локальні потоки і 5 ГБ heap JVM; параметри `--cores` і `--memory` дозволяють змінити конфігурацію. Для зменшення часу на читання gzip за наявності вільного дискового простору можна виконати `python prepare_data.py --file title.akas title.basics` або `python prepare_data.py` для всіх семи файлів. Оригінальні архіви залишаються. Незжаті TSV використовуються автоматично. Для розпакування й результатів може знадобитися багато гігабайтів; перевіряйте диск. У разі нестачі ресурсів запускайте завдання окремо, не використовуйте штучно урізані дані як повні.

## Реалізація

- Extract: явні схеми, табуляція, `\\N` як NULL, тимчасові представлення Spark SQL.
- Transform: фільтри, JOIN, COUNT DISTINCT, GROUP BY, ROW_NUMBER, EXPLODE. Оригінальна назва вибирається однозначно за ідентифікатором; якщо в AKAS немає оригінальної назви, використовується title.basics. `title.crew` перевіряється на етапі огляду, але не потрібна для восьми запитів.
- Завдання 1: регіон UA відповідно до методички, не гарантія мови аудіо. Завдання 4: лише actor/actress з указаними персонажами; JSON-масив персонажів зберігається як текст. Завдання 5: унікальні назви за регіоном, без повторного підрахунку локалізацій. Завдання 6: фактичне число унікальних епізодів за ID серіалу, а не максимальний номер епізоду (нумерація може починатися заново у кожному сезоні). Завдання 7–8: фільми та серіали (movie, tvMovie, tvSeries, tvMiniSeries), без adult, порядок за оцінкою і кількістю голосів як у прикладі методички; мінімальний поріг голосів не вводиться. Це рейтинг за оцінкою, не за абсолютною популярністю. ID вирішує нічиї. Завдання 8: кожен жанр окремо.
- Load: TSV з заголовками у `imdb-results/`, повторне читання і виведення перших рядків. Spark створює каталоги з `part-*.csv` (роздільник — табуляція) та `_SUCCESS`, а portable режим — окремі `.tsv`.

## Git

Створити порожній публічний репозиторій GitHub (без README, license та gitignore), а потім у корені локального проекту:

```cmd
git init -b main
git add .gitignore README.md requirements.txt
git commit -m "Initialize IMDb ETL project"
git remote add origin https://github.com/USERNAME/REPOSITORY.git
git push -u origin main
git switch -c develop
git push -u origin develop
git switch -c feature/etl-core
git add etl_core.py prepare_data.py
git commit -m "Implement IMDb extraction and loading"
git push -u origin feature/etl-core
```

На GitHub створити Pull Request `feature/etl-core` → `develop`, об'єднати. Потім локально:

```cmd
git switch develop
git pull origin develop
git switch -c feature/etl-queries
git add etl_queries.py lab04.py
git commit -m "Implement eight Spark SQL transformations"
git push -u origin feature/etl-queries
```

Створити та об'єднати PR `feature/etl-queries` → `develop`. Нарешті PR `develop` → `main`. Перед здачею перевірити, що репозиторій публічний, код є в main, а великі дані не відстежуються. Якщо Git просить ідентифікацію, налаштувати власні `git config user.name` та `git config user.email`.
