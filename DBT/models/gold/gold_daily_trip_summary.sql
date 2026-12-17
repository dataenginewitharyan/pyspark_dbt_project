-- models/gold/gold_trip_summary.sql

select
    date(trip_start_time) as trip_date,
    count(trip_id) as total_trips,
    sum(fare_amount) as total_revenue,
    avg(fare_amount) as avg_fare
from {{ ref('trips') }}
group by 1