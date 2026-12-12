-- Business analytics on the curated warehouse. Portable subset of Redshift + SQLite SQL
-- (on Redshift: SET search_path TO movies_dw;).   Format:  -- name: <id> | <business question>

-- name: 01_daily_revenue_trend | How is daily revenue trending (7-day average + same-weekday growth)? [latest 14 days]
WITH daily AS (
    SELECT show_date, SUM(total_revenue) AS revenue, SUM(tickets_sold) AS tickets, AVG(occupancy_pct) AS occ
    FROM fact_screenings GROUP BY show_date
)
SELECT show_date, ROUND(revenue, 2) AS revenue, tickets, ROUND(occ, 1) AS avg_occupancy_pct,
       ROUND(AVG(revenue) OVER (ORDER BY show_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2) AS moving_avg_7d,
       ROUND((revenue - LAG(revenue, 7) OVER (ORDER BY show_date)) * 100.0
             / LAG(revenue, 7) OVER (ORDER BY show_date), 1) AS wow_growth_pct
FROM daily
ORDER BY show_date DESC
LIMIT 14;

-- name: 02_top_movies | Which movies earn the most, and how efficiently do they fill seats?
SELECT m.title, m.genre, COUNT(*) AS screenings, SUM(f.tickets_sold) AS tickets,
       ROUND(SUM(f.total_revenue), 2) AS revenue,
       ROUND(SUM(f.total_revenue) * 100.0 / SUM(SUM(f.total_revenue)) OVER (), 1) AS share_of_total_pct,
       ROUND(AVG(f.occupancy_pct), 1) AS avg_occupancy_pct,
       ROUND(SUM(f.total_revenue) / COUNT(*), 2) AS revenue_per_screening
FROM fact_screenings f JOIN dim_movie m ON f.movie_id = m.movie_id
GROUP BY m.title, m.genre
ORDER BY revenue DESC
LIMIT 10;

-- name: 03_occupancy_heatmap | When do seats fill? (avg occupancy % by daypart x weekday)
SELECT daypart,
       ROUND(AVG(CASE WHEN day_of_week = 1 THEN occupancy_pct END), 1) AS mon,
       ROUND(AVG(CASE WHEN day_of_week = 2 THEN occupancy_pct END), 1) AS tue,
       ROUND(AVG(CASE WHEN day_of_week = 3 THEN occupancy_pct END), 1) AS wed,
       ROUND(AVG(CASE WHEN day_of_week = 4 THEN occupancy_pct END), 1) AS thu,
       ROUND(AVG(CASE WHEN day_of_week = 5 THEN occupancy_pct END), 1) AS fri,
       ROUND(AVG(CASE WHEN day_of_week = 6 THEN occupancy_pct END), 1) AS sat,
       ROUND(AVG(CASE WHEN day_of_week = 7 THEN occupancy_pct END), 1) AS sun
FROM fact_screenings
GROUP BY daypart
ORDER BY CASE daypart WHEN 'Matinee' THEN 1 WHEN 'Evening' THEN 2 ELSE 3 END;

-- name: 04_theater_scorecard | Which theatres earn most per available seat (RevPAS)?
SELECT RANK() OVER (ORDER BY SUM(f.total_revenue) / SUM(f.capacity) DESC) AS rank,
       t.theater_name, t.city, t.state, COUNT(*) AS screenings,
       ROUND(SUM(f.total_revenue), 2) AS revenue,
       ROUND(SUM(f.total_revenue) / SUM(f.capacity), 2) AS revenue_per_available_seat,
       ROUND(AVG(f.occupancy_pct), 1) AS avg_occupancy_pct
FROM fact_screenings f JOIN dim_theater t ON f.theater_id = t.theater_id
GROUP BY t.theater_name, t.city, t.state
ORDER BY rank;

-- name: 05_release_decay_curve | How fast does demand decay after release? (the "legs" of a movie)
SELECT days_since_release / 7 AS weeks_since_release,
       COUNT(*) AS screenings,
       ROUND(AVG(occupancy_pct), 1) AS avg_occupancy_pct,
       ROUND(SUM(total_revenue) / COUNT(*), 2) AS revenue_per_screening
FROM fact_screenings
WHERE days_since_release >= 0
GROUP BY days_since_release / 7
ORDER BY weeks_since_release;

-- name: 06_scheduling_opportunities | Which theatre x movie pairs leave the most seats empty? (cut or reschedule)
SELECT t.theater_name, m.title, COUNT(*) AS screenings,
       ROUND(AVG(f.occupancy_pct), 1) AS avg_occupancy_pct,
       SUM(f.capacity - f.tickets_sold) AS empty_seats
FROM fact_screenings f
JOIN dim_theater t ON f.theater_id = t.theater_id
JOIN dim_movie   m ON f.movie_id   = m.movie_id
GROUP BY t.theater_name, m.title
HAVING COUNT(*) >= 15 AND AVG(f.occupancy_pct) < 30
ORDER BY empty_seats DESC
LIMIT 10;

-- name: 07_pricing_candidates | Where do near-sellouts cluster? (candidates for dynamic price increases)
SELECT format, daypart, COUNT(*) AS screenings,
       SUM(CASE WHEN occupancy_pct >= 85 THEN 1 ELSE 0 END) AS near_sellouts,
       ROUND(SUM(CASE WHEN occupancy_pct >= 85 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1) AS pct_near_sellout,
       ROUND(AVG(ticket_price), 2) AS avg_price
FROM fact_screenings
GROUP BY format, daypart
ORDER BY pct_near_sellout DESC
LIMIT 8;

-- name: 08_genre_weekend_lift | Which genres depend most on weekends?
WITH g AS (
    SELECT m.genre,
           AVG(CASE WHEN f.is_weekend THEN f.occupancy_pct END)     AS weekend_occ,
           AVG(CASE WHEN NOT f.is_weekend THEN f.occupancy_pct END) AS weekday_occ,
           COUNT(*) AS screenings
    FROM fact_screenings f JOIN dim_movie m ON f.movie_id = m.movie_id
    GROUP BY m.genre
)
SELECT genre, screenings, ROUND(weekend_occ, 1) AS weekend_occ_pct, ROUND(weekday_occ, 1) AS weekday_occ_pct,
       ROUND(weekend_occ / weekday_occ, 2) AS weekend_lift
FROM g
ORDER BY weekend_lift DESC;
