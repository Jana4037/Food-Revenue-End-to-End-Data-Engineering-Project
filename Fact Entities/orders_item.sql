
use database Resaurant_Pipeline;
use schema stage_schema;

create or replace table stage_schema.orderitem (
    orderitemid text,
    orderid text,
    menuid text,
    quantity text,
    price text,
    subtotal text,
    createddate text,
    modifieddate text,
    _stg_file_name text,
    _stg_file_load_ts timestamp,
    _stg_file_md5 text,
    _copy_data_ts timestamp default current_timestamp
);

create or replace stream stage_schema.orderitem_stream
on table stage_schema.orderitem
append_only = true;

list @stage_schema.csv_stage/initial/order-item;

copy into stage_schema.orderitem (
    orderitemid,
    orderid,
    menuid,
    quantity,
    price,
    subtotal,
    createddate,
    modifieddate,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5,
    _copy_data_ts
)
from (
    select
        t.$1::text as orderitemid,
        t.$2::text as orderid,
        t.$3::text as menuid,
        t.$4::text as quantity,
        t.$5::text as price,
        t.$6::text as subtotal,
        t.$7::text as createddate,
        t.$8::text as modifieddate,
        metadata$filename as _stg_file_name,
        metadata$file_last_modified as _stg_file_load_ts,
        metadata$file_content_key as _stg_file_md5,
        current_timestamp as _copy_data_ts
    from @stage_schema.csv_stage/initial/order-item/ t
)
file_format = (format_name = 'stage_schema.csv_file_format');

select * from stage_schema.orderitem;

create or replace table silver.order_item (
    order_item_sk number autoincrement primary key,
    order_item_id number,
    order_id_fk number,
    menu_id_fk number,
    quantity float,
    price float,
    subtotal float,
    created_dt timestamp,
    modified_dt timestamp,
    _stg_file_name varchar(255),
    _stg_file_load_ts timestamp,
    _stg_file_md5 varchar(255),
    _copy_data_ts timestamp default current_timestamp
);

create or replace stream silver.order_item_stream
on table silver.order_item;

select * from silver.order_item;

merge into silver.order_item as t
using stage_schema.orderitem_stream as s
on
    t.order_item_id = s.orderitemid
    and t.order_id_fk = s.orderid
    and t.menu_id_fk = s.menuid
when matched then
update set
    t.quantity = s.quantity,
    t.price = s.price,
    t.subtotal = s.subtotal,
    t.created_dt = s.createddate,
    t.modified_dt = s.modifieddate,
    t._stg_file_name = s._stg_file_name,
    t._stg_file_load_ts = s._stg_file_load_ts,
    t._stg_file_md5 = s._stg_file_md5,
    t._copy_data_ts = s._copy_data_ts
when not matched then
insert (
    order_item_id,
    order_id_fk,
    menu_id_fk,
    quantity,
    price,
    subtotal,
    created_dt,
    modified_dt,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5,
    _copy_data_ts
)
values (
    s.orderitemid,
    s.orderid,
    s.menuid,
    s.quantity,
    s.price,
    s.subtotal,
    s.createddate,
    s.modifieddate,
    s._stg_file_name,
    s._stg_file_load_ts,
    s._stg_file_md5,
    current_timestamp()
);

list @stage_sch.csv_stg/delta/order-items/;

copy into stage_sch.orderitem (
    orderitemid,
    orderid,
    menuid,
    quantity,
    price,
    subtotal,
    createddate,
    modifieddate,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5,
    _copy_data_ts
)
from (
    select
        t.$1::text as orderitemid,
        t.$2::text as orderid,
        t.$3::text as menuid,
        t.$4::text as quantity,
        t.$5::text as price,
        t.$6::text as subtotal,
        t.$7::text as createddate,
        t.$8::text as modifieddate,
        metadata$filename as _stg_file_name,
        metadata$file_last_modified as _stg_file_load_ts,
        metadata$file_content_key as _stg_file_md5,
        current_timestamp as _copy_data_ts
    from @stage_sch.csv_stg/delta/order-items/ t
)
file_format = (format_name = 'stage_sch.csv_file_format');

copy into stage_schema.orderitem
from (
    select 
        t.$1::text as orderitemid,
        t.$2::text as orderid,
        t.$3::text as menuid,
        t.$4::text as quantity,
        t.$5::text as price,
        t.$6::text as subtotal,
        t.$7::text as createddate,
        t.$8::text as modifieddate,
        metadata$filename as _stg_file_name,
        metadata$file_last_modified as _stg_file_load_ts,
        metadata$file_content_key as _stg_file_md5,
        current_timestamp as _copy_data_ts
    from @stage_schema.csv_stage/delta/orders-items/ t
)
file_format = (format_name = 'stage_schema.csv_file_format')
