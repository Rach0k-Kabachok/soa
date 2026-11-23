INSERT INTO daily_metrics
WITH
    raw AS (SELECT * FROM events),
    day AS (SELECT * FROM raw WHERE toDate(timestamp) = {date:Date}),
    first_views AS (
        SELECT user_id, min(toDate(timestamp)) AS cohort
        FROM raw WHERE event_type = 'VIEW_STARTED' GROUP BY user_id
    ),
    cohort_users AS (SELECT user_id FROM first_views WHERE cohort = {date:Date}),
    returns AS (
        SELECT toUInt64(dateDiff('day', {date:Date}, toDate(timestamp))) AS age,
               uniqExact(user_id) AS users
        FROM raw WHERE user_id IN (SELECT user_id FROM cohort_users)
            AND toDate(timestamp) BETWEEN {date:Date} AND addDays({date:Date}, 7)
        GROUP BY age
    ),
    retention AS (
        SELECT number AS age,
            if(addDays({date:Date}, number) > today(), NULL,
                if(number = 0, 1., ifNull(r.users, 0) / greatest((SELECT count() FROM cohort_users), 1))) AS value
        FROM numbers(8) AS n LEFT JOIN returns AS r ON n.number = r.age
        WHERE (SELECT count() FROM cohort_users) > 0
    )
SELECT {date:Date}, metric, dimension, value, now64(3, 'UTC') FROM (
    SELECT 'dau' AS metric, '' AS dimension, toFloat64(uniqExact(user_id)) AS value FROM day
    UNION ALL
    SELECT 'avg_watch_seconds', '', ifNotFinite(avgIf(progress_seconds, event_type = 'VIEW_FINISHED'), 0) FROM day
    UNION ALL
    SELECT 'conversion', '', ifNull(countIf(event_type = 'VIEW_FINISHED') / nullIf(countIf(event_type = 'VIEW_STARTED'), 0), 0) FROM day
    UNION ALL
    SELECT 'movie_views', movie_id, toFloat64(countIf(event_type = 'VIEW_STARTED')) FROM day
        GROUP BY movie_id HAVING countIf(event_type = 'VIEW_STARTED') > 0
    UNION ALL
    SELECT 'retention', toString(age), assumeNotNull(value) FROM retention WHERE value IS NOT NULL
);
