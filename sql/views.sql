SELECT *
FROM clickstream_db.clickstream_megazone_clickstream_processed_demo;


CREATE OR REPLACE VIEW clickstream_db.v_clickstream_events AS
SELECT
    event_id,
    event_type,
    event_time,
    user.user_id            AS user_id,
    user.session_id         AS session_id,
    user.is_logged_in       AS is_logged_in,
    product.product_id      AS product_id,
    product.name            AS product_name,
    product.brand           AS product_brand,
    product.category        AS product_category,
    product.price           AS product_price,
    product.currency        AS product_currency,
    page.url                AS page_url,
    page.referrer           AS page_referrer,
    device.device_type      AS device_type,
    device.browser          AS device_browser,
    device.os               AS device_os,
    device.user_agent       AS user_agent,
    geo.city                AS geo_city,
    geo.region              AS geo_region,
    geo.country             AS geo_country,
    network.ip_address      AS ip_address,
    year,
    month,
    day
FROM clickstream_db.clickstream_megazone_clickstream_processed_demo;

CREATE OR REPLACE VIEW clickstream_db.v_product_events AS
SELECT
    product_id,
    product_name,
    product_brand,
    product_category,
    event_type,
    COUNT(*) AS event_count
FROM clickstream_db.v_clickstream_events
GROUP BY
    product_id,
    product_name,
    product_brand,
    product_category,
    event_type;

CREATE OR REPLACE VIEW clickstream_db.v_user_activity AS
SELECT
    user_id,
    COUNT(DISTINCT session_id) AS sessions,
    COUNT(*) AS total_events,
    MIN(event_time) AS first_seen,
    MAX(event_time) AS last_seen
FROM clickstream_db.v_clickstream_events
GROUP BY user_id;

CREATE OR REPLACE VIEW clickstream_db.v_daily_traffic AS
SELECT
    year,
    month,
    day,
    COUNT(*) AS total_events,
    COUNT(DISTINCT user_id) AS unique_users,
    COUNT(DISTINCT session_id) AS sessions
FROM clickstream_db.v_clickstream_events
GROUP BY year, month, day
ORDER BY year, month, day;


SELECT * FROM clickstream_db.v_clickstream_events LIMIT 5;

SELECT product_brand, COUNT(*)
FROM clickstream_db.v_clickstream_events
GROUP BY product_brand
ORDER BY COUNT(*) DESC;

SELECT *
FROM clickstream_db.v_daily_traffic
WHERE year = '2025' AND month = '12' AND day = '25';


select * from clickstream_db.v_product_events;



