SELECT mk.keyword_id AS group_key, COUNT(*) AS joined_rows
            FROM cast_info_bounded ci
            INNER JOIN movie_info_bounded mi ON ci.movie_id = mi.movie_id
            INNER JOIN movie_keyword_bounded mk ON mi.movie_id = mk.movie_id
            INNER JOIN movie_companies_bounded mc ON mi.movie_id = mc.movie_id
            GROUP BY mk.keyword_id;
