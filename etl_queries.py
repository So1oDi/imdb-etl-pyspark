"""Вісім завдань лабораторної роботи (Spark SQL)."""
TASKS = {
    1: ('Назви для регіону UA', 'task1_ukrainian_titles', ('title.akas',), '''
        SELECT DISTINCT titleId AS tconst, title AS title_in_Ukrainian
        FROM title_akas WHERE region = 'UA' AND title IS NOT NULL
    '''),
    2: ('Люди, народжені у XIX столітті', 'task2_people_19th_century', ('name.basics',), '''
        SELECT nconst, primaryName, birthYear FROM name_basics
        WHERE birthYear BETWEEN 1801 AND 1900 AND primaryName IS NOT NULL
    '''),
    3: ('Фільми тривалістю понад 120 хвилин', 'task3_long_movies', ('title.basics', 'title.akas'), '''
        SELECT b.tconst, COALESCE(a.aka_title, b.originalTitle, b.primaryTitle) AS title_original,
               b.runtimeMinutes AS duration_in_minutes
        FROM title_basics b LEFT JOIN original_titles a ON b.tconst = a.titleId
        WHERE b.titleType IN ('movie', 'tvMovie') AND b.runtimeMinutes > 120
    '''),
    4: ('Актори, назви фільмів та персонажі', 'task4_actors_characters', ('title.principals', 'name.basics', 'title.akas', 'title.basics'), '''
        SELECT p.tconst, p.nconst, n.primaryName AS actor_name,
               COALESCE(a.aka_title, b.originalTitle, b.primaryTitle) AS title,
               p.category, p.characters
        FROM title_principals p
        JOIN name_basics n ON p.nconst = n.nconst
        LEFT JOIN title_basics b ON p.tconst = b.tconst
        LEFT JOIN original_titles a ON p.tconst = a.titleId
        WHERE p.category IN ('actor', 'actress')
          AND p.characters IS NOT NULL AND p.characters <> '[]'
          AND COALESCE(a.aka_title, b.originalTitle, b.primaryTitle) IS NOT NULL
    '''),
    5: ('Топ-100 регіонів за кількістю adult-назв', 'task5_adult_by_region', ('title.basics', 'title.akas'), '''
        SELECT a.region, COUNT(DISTINCT b.tconst) AS adult_count
        FROM title_basics b JOIN title_akas a ON b.tconst = a.titleId
        WHERE b.isAdult = 1 AND a.region IS NOT NULL
        GROUP BY a.region ORDER BY adult_count DESC, a.region ASC LIMIT 100
    '''),
    6: ('Топ-50 серіалів за кількістю епізодів', 'task6_top50_series', ('title.episode', 'title.basics', 'title.akas'), '''
        WITH counts AS (
            SELECT parentTconst, COUNT(DISTINCT tconst) AS episode_count
            FROM title_episode WHERE parentTconst IS NOT NULL GROUP BY parentTconst
        ), ranked AS (
            SELECT parentTconst, episode_count,
                   ROW_NUMBER() OVER (ORDER BY episode_count DESC, parentTconst) AS series_rank
            FROM counts
        )
        SELECT r.series_rank, r.parentTconst AS tconst,
               COALESCE(a.aka_title, b.originalTitle, b.primaryTitle, r.parentTconst) AS title,
               r.episode_count
        FROM ranked r LEFT JOIN title_basics b ON r.parentTconst = b.tconst
        LEFT JOIN original_titles a ON r.parentTconst = a.titleId
        WHERE r.series_rank <= 50 ORDER BY r.series_rank
    '''),
    7: ('Топ-10 назв за кожне десятиліття', 'task7_top10_by_decade', ('title.basics', 'title.ratings', 'title.akas'), '''
        WITH movies AS (
            SELECT b.tconst, COALESCE(a.aka_title, b.originalTitle, b.primaryTitle) AS title,
                   CAST(FLOOR(b.startYear / 10) * 10 AS INT) AS decade, r.averageRating, r.numVotes
            FROM title_basics b JOIN title_ratings r ON b.tconst = r.tconst
            LEFT JOIN original_titles a ON b.tconst = a.titleId
            WHERE b.isAdult = 0 AND b.startYear IS NOT NULL AND r.averageRating IS NOT NULL
              AND b.titleType IN ('movie', 'tvMovie', 'tvSeries', 'tvMiniSeries')
        ), ranked AS (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY decade
                ORDER BY averageRating DESC, numVotes DESC, tconst) AS rank_in_decade
            FROM movies
        )
        SELECT decade, rank_in_decade, tconst, title, averageRating, numVotes
        FROM ranked WHERE rank_in_decade <= 10 ORDER BY decade DESC, rank_in_decade
    '''),
    8: ('Топ-10 назв за кожним жанром', 'task8_top10_by_genre', ('title.basics', 'title.ratings', 'title.akas'), '''
        WITH movies AS (
            SELECT b.tconst, COALESCE(a.aka_title, b.originalTitle, b.primaryTitle) AS title,
                   EXPLODE(SPLIT(b.genres, ',')) AS genre, r.averageRating, r.numVotes
            FROM title_basics b JOIN title_ratings r ON b.tconst = r.tconst
            LEFT JOIN original_titles a ON b.tconst = a.titleId
            WHERE b.isAdult = 0 AND b.genres IS NOT NULL AND r.averageRating IS NOT NULL
              AND b.titleType IN ('movie', 'tvMovie', 'tvSeries', 'tvMiniSeries')
        ), ranked AS (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY genre
                ORDER BY averageRating DESC, numVotes DESC, tconst) AS rank_in_genre
            FROM movies
        )
        SELECT genre, rank_in_genre, tconst, title, averageRating, numVotes
        FROM ranked WHERE rank_in_genre <= 10 ORDER BY genre, rank_in_genre
    '''),
}
