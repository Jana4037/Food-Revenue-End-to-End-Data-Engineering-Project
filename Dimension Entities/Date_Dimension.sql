use database Resaurant_Pipeline;
use schema stage_schema;

create or replace table gold.date_dimension(
date_dim_hk number primary key,
calendar_date date,
year number,
quarter number,
month number,
week number,
day_of_year number,
day_of_week number,
day_of_the_month number,
day_name string
);

insert into gold.date_dimension
with daterec as 
(
select try_to_date('2024-12-01') as date_1,
year(date_1) as year,
quarter(date_1) as quarter,
month(date_1) as month,
week(date_1) as week,
dayofyear(date_1) as day_of_year,
dayofweek(date_1) as day_of_week,
day(date_1) as day_of_the_month,
dayname(date_1) as day_name

union all

select dateadd('day', -1, date_1) as date_2 ,
year(date_2) as year,
quarter(date_2) as quarter,
month(date_2) as month,
week(date_2) as week,
dayofyear(date_2) as day_of_year,
dayofweek(date_2) as day_of_week,
day(date_2) as day_of_the_month,
dayname(date_2) as day_name
from daterec
where date_2 > (select date(min(order_date)) from silver.orders)
)
select hash(SHA1_hex(date_1)) as DATE_DIM_HK,
* from daterec;

