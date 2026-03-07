use database Resaurant_Pipeline;
use schema stage_schema;

create or replace table stage_schema.menu (
    menuid text  ,     
    restaurantid text ,     
    itemname text,        
    description text,        
    price text,             
    category text,  
    availability text,      
    itemtype text,        
    createddate text,      
    modifieddate text, 
    _stg_file_name text,
    _stg_file_load_ts timestamp,
    _stg_file_md5 text,
    _copy_data_ts timestamp default current_timestamp()
);

create or replace stream stage_schema.menu_stream 
on table stage_schema.menu
append_only = true;

copy into stage_schema.menu
from (
    select 
        t.$1::text as menuid,
        t.$2::text as restaurantid,
        t.$3::text as itemname,
        t.$4::text as description,
        t.$5::text as price,
        t.$6::text as category,
        t.$7::text as availability,
        t.$8::text as itemtype,
        t.$9::text as createddate,
        t.$10::text as modifieddate,
        metadata$filename as _stg_file_name,
        metadata$file_last_modified as _stg_file_load_ts,
        metadata$file_content_key as _stg_file_md5,
        current_timestamp as _copy_data_ts
    from @stage_schema.csv_stage/initial/menu t
)
file_format = (format_name = 'stage_schema.csv_file_format');

select * from menu;

//------------------silver_table-----------------------//

create or replace table silver.menu (
    menu_sk int autoincrement primary key,
    menu_id int not null,
    restaurant_id_fk int,
    item_name string not null,
    description string not null,
    price float not null,
    category string,
    availability boolean,
    item_type string,
    created_dt timestamp_tz,
    modified_dt timestamp_tz,
    _stg_file_name text,
    _stg_file_load_ts timestamp,
    _stg_file_md5 text,
    _copy_data_ts timestamp default current_timestamp()
);

create or replace stream silver.menu_stream
on table silver.menu;

merge into silver.menu as t
using (
    select
        try_cast(menuid as int) as menu_id,
        try_cast(restaurantid as int) as restaurant_id_fk,
        trim(itemname) as item_name,
        trim(description) as description,
        try_cast(price as float) as price,
        trim(category) as category,
        case
            when lower(availability) = 'true' then true
            when lower(availability) = 'false' then false
            else null
        end as availability,
        trim(itemtype) as item_type,
        try_cast(createddate as timestamp_tz) as created_dt,
        try_cast(modifieddate as timestamp_tz) as modified_dt,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    from stage_schema.menu
) as s
on s.menu_id = t.menu_id

when matched then
update set
    restaurant_id_fk = s.restaurant_id_fk,
    item_name = s.item_name,
    description = s.description,
    price = s.price,
    category = s.category,
    availability = s.availability,
    item_type = s.item_type,
    created_dt = s.created_dt,
    modified_dt = s.modified_dt,
    _stg_file_name = s._stg_file_name,
    _stg_file_load_ts = s._stg_file_load_ts,
    _stg_file_md5 = s._stg_file_md5,
    _copy_data_ts = current_timestamp()

when not matched then
insert (
    menu_id,
    restaurant_id_fk,
    item_name,
    description,
    price,
    category,
    availability,
    item_type,
    created_dt,
    modified_dt,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5,
    _copy_data_ts
)
values (
    s.menu_id,
    s.restaurant_id_fk,
    s.item_name,
    s.description,
    s.price,
    s.category,
    s.availability,
    s.item_type,
    s.created_dt,
    s.modified_dt,
    s._stg_file_name,
    s._stg_file_load_ts,
    s._stg_file_md5,
    current_timestamp()
);

//==========gold-==============//

create or replace table gold.menu_dimension (
    menu_dim_hk number primary key,
    menu_id int not null,
    restaurant_id_fk int not null,
    item_name string,
    description string,
    price decimal(10,2),
    category string,
    availability boolean,
    item_type string,
    eff_start_date timestamp_ntz,
    eff_end_date timestamp_ntz,
    is_current boolean
);

merge into gold.menu_dimension as t
using silver.menu_stream as s
on
    t.menu_id = s.menu_id and
    t.restaurant_id_fk = s.restaurant_id_fk

when matched
    and s.metadata$action = 'DELETE'
    and s.metadata$isupdate = 'TRUE'
then
update set
    t.eff_end_date = current_timestamp(),
    t.is_current = FALSE

when not matched
    and s.metadata$action = 'INSERT'
then
insert (
    menu_dim_hk,
    menu_id,
    restaurant_id_fk,
    item_name,
    description,
    price,
    category,
    availability,
    item_type,
    eff_start_date,
    eff_end_date,
    is_current
)
values (
    hash(sha1_hex(concat(
        s.menu_id,
        s.restaurant_id_fk
    ))),
    s.menu_id,
    s.restaurant_id_fk,
    s.item_name,
    s.description,
    s.price,
    s.category,
    s.availability,
    s.item_type,
    current_timestamp(),
    null,
    true
);

copy into stage_schema.menu
from (
    select 
        t.$1::text as menuid,
        t.$2::text as restaurantid,
        t.$3::text as itemname,
        t.$4::text as description,
        t.$5::text as price,
        t.$6::text as category,
        t.$7::text as availability,
        t.$8::text as itemtype,
        t.$9::text as createddate,
        t.$10::text as modifieddate,
        metadata$filename as _stg_file_name,
        metadata$file_last_modified as _stg_file_load_ts,
        metadata$file_content_key as _stg_file_md5,
        current_timestamp as _copy_data_ts
    from @stage_schema.csv_stage/delta/menu/ t
)
file_format = (format_name = 'stage_schema.csv_file_format')