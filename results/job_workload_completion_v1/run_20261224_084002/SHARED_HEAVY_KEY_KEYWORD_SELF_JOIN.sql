SELECT l.keyword_id AS group_key, COUNT(*) AS joined_rows FROM heavy_keyword_left l INNER JOIN heavy_keyword_right r ON l.keyword_id = r.keyword_id GROUP BY l.keyword_id;
