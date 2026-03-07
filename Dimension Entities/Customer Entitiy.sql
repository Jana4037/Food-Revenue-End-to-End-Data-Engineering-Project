use database Resaurant_Pipeline;
use schema stage_schema;

create or replace table stage_schema.customer (
    customerid text,                 
    name text,                         
    mobile text,
    email text,
    loginbyusing text,               
    gender text,
    dob text,
    anniversary text,             
    preferences text,              
    createddate text,                 
    modifieddate text,               
    _stg_file_name text,
    _stg_file_load_ts timestamp,
    _stg_file_md5 text,
    _copy_data_ts timestamp default current_timestamp
);

create or replace stream stage_schema.customer_stream 
on table stage_schema.customer
append_only = true;

copy into  stage_schema.customer
from (
    select 
        t.$1::text as customerid,
        t.$2::text as name,
        t.$3::text as mobile,
        t.$4::text as email,
        t.$5::text as loginbyusing,
        t.$6::text as gender,
        t.$7::text as dob,
        t.$8::text as anniversary,
        t.$9::text as preferences,
        t.$10::text as createddate,
        t.$11::text as modifieddate,
        metadata$filename as _stg_file_name,
        metadata$file_last_modified as _stg_file_load_ts,
        metadata$file_content_key as _stg_file_md5,
        current_timestamp as _copy_data_ts
    from @stage_schema.csv_stage/initial/customer/customers-initial.csv t
)
file_format = (format_name = 'stage_schema.csv_file_format');

select * from stage_schema.customer;
select * from stage_schema.customer_stream;

create or replace table silver.customer (
    customer_sk number autoincrement primary key,
    customer_id string not null, 
    name string(50) not null,                    
    mobile string(15),                                      
    email string(50) ,                                          
    login_by_using string(50),                                   
    gender string(10) ,                                           
    dob date , 
    anniversary date,
    preferences string,
    created_dt timestamp_tz default current_timestamp,
    modified_dt timestamp_tz,
    _stg_file_name string,
    _stg_file_load_ts timestamp_tz,
    _stg_file_md5 string,    
    _copy_data_ts timestamp_ntz default current_timestamp
);

create or replace stream silver.customer_stream
on table silver.customer;

select * from silver.customer_stream;

merge into silver.customer as t
using (
    select 
        try_cast(customerid as string) as customer_id,
        try_cast(name as string) as name,
        try_cast(mobile as string) as mobile,
        try_cast(email as string(50)) as email,
        try_cast(loginbyusing as string) as loginbyusing,
        try_cast(gender as string) as gender, 
        try_to_date(dob,'YYYY-MM-DD') as dob,
        try_to_date(anniversary,'YYYY-MM-DD') as anniversary,
        try_cast(preferences as string) as preferences,
        try_to_timestamp_tz(createddate, 'YYYY-MM-DD HH24:MI:SS') as createddate,
        try_to_timestamp_tz(modifieddate,'YYYY-MM-DD HH24:MI:SS') as modifieddate,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    from stage_schema.customer_stream
) as s
on t.customer_id = s.customer_id
when matched then
    update set 
        t.name = s.name,
        t.mobile = s.mobile,
        t.email = s.email,
        t.login_by_using = s.loginbyusing,
        t.gender = s.gender,
        t.dob = s.dob,
        t.anniversary = s.anniversary,
        t.preferences = s.preferences,
        t.created_dt = s.createddate,
        t.modified_dt = s.modifieddate,
        t._stg_file_name = s._stg_file_name,
        t._stg_file_load_ts = s._stg_file_load_ts,
        t._stg_file_md5 = s._stg_file_md5,
        t._copy_data_ts = s._copy_data_ts
when not matched then
    insert (
        customer_id,
        name,
        mobile,
        email,
        login_by_using,
        gender,
        dob,
        anniversary,
        preferences,
        created_dt,
        modified_dt,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    )
    VALUES (
        s.customer_id,
        s.name,
        s.mobile,
        s.email,
        s.loginbyusing,
        s.gender,
        s.dob,
        s.anniversary,
        s.preferences,
        s.createddate,
        s.modifieddate,
        s._stg_file_name,
        s._stg_file_load_ts,
        s._stg_file_md5,
        s._copy_data_ts
    );

//-----gold layer-----/
create or replace table gold.customer_dimension (
    customer_hk number primary key,
    customer_id string not null, 
    name string(50) not null,                    
    mobile string(15),                                      
    email string(50) ,                                          
    login_by_using string(50),                                   
    gender string(10) ,                                           
    dob date , 
    anniversary date,
    preferences string,                                         -- Preferences
    eff_start_date timestamp_tz,                                 -- Effective start date
    eff_end_date timestamp_tz,                                   -- Effective end date (NULL if active)
    is_current boolean  
);

merge into 
    gold.customer_dimension as t
using 
    silver.customer_stream as s
on 
    t.customer_id = s.customer_id 
when matched and s.metadata$action = 'DELETE' and s.metadata$isupdate = 'TRUE' then
    update set 
        t.eff_end_date = current_timestamp,
        t.is_current = false
when not matched and s.metadata$action = 'INSERT' then
    insert (
        customer_hk,
        customer_id,
        name,
        mobile,
        email,
        login_by_using,
        gender,
        dob,
        anniversary,
        preferences,
        eff_start_date,
        eff_end_date,
        is_current
    )
    values (
        hash(SHA1_hex(CONCAT(s.customer_id, s.name, s.mobile))),
        s.customer_id,
        s.name,
        s.mobile,
        s.email,
        s.login_by_using,
        s.gender,
        s.dob,
        s.anniversary,
        s.preferences,
        current_timestamp,
        null,
        true
    );

    select * from gold.customer_dimension;

    copy into  stage_schema.customer
from (
    select 
        t.$1::text as customerid,
        t.$2::text as name,
        t.$3::text as mobile,
        t.$4::text as email,
        t.$5::text as loginbyusing,
        t.$6::text as gender,
        t.$7::text as dob,
        t.$8::text as anniversary,
        t.$9::text as preferences,
        t.$10::text as createddate,
        t.$11::text as modifieddate,
        metadata$filename as _stg_file_name,
        metadata$file_last_modified as _stg_file_load_ts,
        metadata$file_content_key as _stg_file_md5,
        current_timestamp as _copy_data_ts
    from @stage_schema.csv_stage/delta/customer/day-02-insert-update.csv  t
)
file_format = (format_name = 'stage_schema.csv_file_format')