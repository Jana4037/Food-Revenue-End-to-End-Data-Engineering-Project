use database Resaurant_Pipeline;
use schema stage_schema;

create or replace table stage_schema.orders (
    orderid text,
    customerid text,
    restaurantid text,
    orderdate text,
    totalamount text,
    status text,
    paymentmethod text,
    createddate text,
    modifieddate text,
    _stg_file_name text,
    _stg_file_load_ts timestamp,
    _stg_file_md5 text,
    _copy_data_ts timestamp default current_timestamp
);

create or replace stream stage_schema.orders_stream 
on table stage_schema.orders
append_only = true;

copy into stage_schema.orders 
from (
    select 
        t.$1::text as orderid,
        t.$2::text as customerid,
        t.$3::text as restaurantid,
        t.$4::text as orderdate,
        t.$5::text as totalamount,
        t.$6::text as status,
        t.$7::text as paymentmethod,
        t.$8::text as createddate,
        t.$9::text as modifieddate,
        metadata$filename as _stg_file_name,
        metadata$file_last_modified as _stg_file_load_ts,
        metadata$file_content_key as _stg_file_md5,
        current_timestamp as _copy_data_ts
    from @stage_schema.csv_stage/initial/orders/orders-initial.csv t
)
file_format = (format_name = 'stage_schema.csv_file_format');

create or replace table silver.orders (
    order_sk number autoincrement primary key,
    order_id bigint unique,
    customer_id_fk bigint,
    restaurant_id_fk bigint,
    order_date timestamp,
    total_amount decimal(10,2),
    status string,
    payment_method string,
    created_dt timestamp_tz,
    modified_dt timestamp_tz,
    _stg_file_name string,
    _stg_file_load_ts timestamp_ntz,
    _stg_file_md5 string,
    _copy_data_ts timestamp_ntz default current_timestamp
);

create or replace stream silver.orders_stream 
on table silver.orders;

merge into silver.orders as t
using stage_schema.orders_stream as s
on t.order_id = try_to_number(s.orderid)
when matched then
update set
    t.total_amount = try_to_decimal(s.totalamount),
    t.status = s.status,
    t.payment_method = s.paymentmethod,
    t.modified_dt = try_to_timestamp_tz(s.modifieddate),
    t._stg_file_name = s._stg_file_name,
    t._stg_file_load_ts = s._stg_file_load_ts,
    t._stg_file_md5 = s._stg_file_md5,
    t._copy_data_ts = current_timestamp
when not matched then
insert (
    order_id,
    customer_id_fk,
    restaurant_id_fk,
    order_date,
    total_amount,
    status,
    payment_method,
    created_dt,
    modified_dt,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5,
    _copy_data_ts
)
values (
    try_to_number(s.orderid),
    try_to_number(s.customerid),
    try_to_number(s.restaurantid),
    try_to_timestamp(s.orderdate),
    try_to_decimal(s.totalamount),
    s.status,
    s.paymentmethod,
    try_to_timestamp_tz(s.createddate),
    try_to_timestamp_tz(s.modifieddate),
    s._stg_file_name,
    s._stg_file_load_ts,
    s._stg_file_md5,
    current_timestamp
);


copy into stage_schema.orders 
from (
    select 
        t.$1::text as orderid,
        t.$2::text as customerid,
        t.$3::text as restaurantid,
        t.$4::text as orderdate,
        t.$5::text as totalamount,
        t.$6::text as status,
        t.$7::text as paymentmethod,
        t.$8::text as createddate,
        t.$9::text as modifieddate,
        metadata$filename as _stg_file_name,
        metadata$file_last_modified as _stg_file_load_ts,
        metadata$file_content_key as _stg_file_md5,
        current_timestamp as _copy_data_ts
    from @stage_schema.csv_stage/delta/orders/day-02-orders.csv t
)
file_format = (format_name = 'stage_schema.csv_file_format')
on_error = abort_statement;

select date(min(order_date)) from silver.orders;