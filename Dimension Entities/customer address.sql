use database Resaurant_Pipeline;
use schema stage_schema;

create or replace table stage_schema.customeraddress (
    addressid text,           
    customerid text,                
    flatno text,                  
    houseno text,                   
    floorno text,        
    building text,  
    landmark text, 
    locality text, 
    city text,             
    state text,                
    pincode text,              
    coordinates text, 
    primaryflag text,    
    addresstype text,   
    createddate text,      
    modifieddate text,      
    _stg_file_name text,
    _stg_file_load_ts timestamp,
    _stg_file_md5 text,
    _copy_data_ts timestamp default current_timestamp()
    );

create or replace stream stage_schema.customeraddress_stream 
on table stage_schema.customeraddress
append_only = true;

copy into stage_schema.customeraddress from (
select t.$1::text as addressid,
        t.$2::text as customerid,
        t.$3::text as flatno,
        t.$4::text as houseno,
        t.$5::text as floorno,
        t.$6::text as building,
        t.$7::text as landmark,
        t.$8::text as locality,
        t.$9::text as city,
        t.$10::text as State,
        t.$11::text as Pincode,
        t.$12::text as coordinates,
        t.$13::text as primaryflag,
        t.$14::text as addresstype,
        t.$15::text as createddate,
        t.$16::text as modifieddate,
        metadata$filename as _stg_file_name,
        metadata$file_last_modified as _stg_file_load_ts,
        metadata$file_content_key as _stg_file_md5,
        current_timestamp as _copy_data_ts
    from @stage_schema.csv_stage/initial/customer-address t
)
file_format = (format_name = 'stage_schema.csv_file_format');

select * from customeraddress;

//------------------silver layer------------------------//
create or replace table silver.customer_address (
    customer_address_sk number autoincrement primary key,
    address_id int,   
    customer_id_fk int, 
    flat_no string,                    
    house_no string,               
    floorno string,              
    building string,             
    landmark string,                
    locality STRING,           
    city string,                  
    state string,                    
    pincode string,             
    coordinates string,        
    primary_flag string,
    address_type string,              
    created_date timestamp_tz,      
    modified_date timestamp_tz,
    _stg_file_name string,
    _stg_file_load_ts timestamp,
    _stg_file_md5 string,
    _copy_data_ts timestamp default current_timestamp
);

create or replace stream silver.customer_address_stream
on table silver.customer_address;

merge into silver.customer_address as t
using ( select 
        try_cast(addressid as int) as address_id,
        try_cast(customerid as int) as customer_id_fk,
        flatno as flat_no,
        houseno as house_no,
        floorno,
        building,
        landmark,
        locality,
        city,
        state,
        pincode,
        coordinates,
        primaryflag as primary_flag,
        addresstype as address_type,
        try_to_timestamp_tz(createddate, 'YYYY-MM-DD HH24:MI:SS') AS created_date,
        try_to_timestamp_tz(modifieddate, 'YYYY-MM-DD HH24:MI:SS') AS modified_date,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    from stage_schema.customeraddress_stream 
) as s
ON s.address_id = t.address_id and s.customer_id_fk = t.customer_id_fk
when not matched then
    insert (
        address_id,
        customer_id_fk,
        flat_no,
        house_no,
        floorno,
        building,
        landmark,
        locality,
        city,
        state,
        pincode,
        coordinates,
        primary_flag,
        address_type,
        created_date,
        modified_date,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    )
    values (
        s.address_id,
        s.customer_id_fk,
        s.flat_no,
        s.house_no,
        s.floorno,
        s.building,
        s.landmark,
        s.locality,
        s.city,
        s.state,
        s.pincode,
        s.coordinates,
        s.primary_flag,
        s.address_type,
        s.created_date,
        s.modified_date,
        s._stg_file_name,
        s._stg_file_load_ts,
        s._stg_file_md5,
        s._copy_data_ts
    )
when matched then update set
        t.flat_no = s.flat_no,
        t.house_no = s.house_no,
        t.floorno = s.floorno,
        t.building = s.building,
        t.landmark = s.landmark,
        t.locality = s.locality,
        t.city = s.city,
        t.state = s.state,
        t.pincode = s.pincode,
        t.coordinates = s.coordinates,
        t.primary_flag = s.primary_flag,
        t.address_type = s.address_type,
        t.created_date = s.created_date,
        t.modified_date = s.modified_date,
        t._stg_file_name = s._stg_file_name,
        t._stg_file_load_ts = s._stg_file_load_ts,
        t._stg_file_md5 = s._stg_file_md5,
        t._copy_data_ts = s._copy_data_ts;

 //=--------gold layer----------------//
 create or replace table gold.customer_address_dimension(
    customer_address_hk number primary key,
    address_id int,   
    customer_id_fk int, 
    flat_no string,                    
    house_no string,               
    floorno string,              
    building string,             
    landmark string,                
    locality STRING,           
    city string,                  
    state string,                    
    pincode string,             
    coordinates string,        
    primary_flag string,
    address_type string,            
    eff_start_date timestamp_tz,                             -- Effective start date
    eff_end_date timestamp_tz,                                   -- Effective end date (NULL if active)
    is_current boolean                                           -- Flag to indicate the current record
);


merge into 
    gold.customer_address_dimension as t
USING 
    silver.customer_address_stream as s
ON 
    t.address_id = s.address_id and
    t.customer_id_fk = s.customer_id_fk 
when matched 
    and s.METADATA$ACTION = 'DELETE' AND s.METADATA$ISUPDATE = 'TRUE' THEN
    update set 
        t.eff_end_date = current_timestamp(),
        t.is_current = false

when not matched and s.METADATA$ACTION = 'INSERT' then
    insert (
         customer_address_hk,
    address_id,   
    customer_id_fk, 
    flat_no,                    
    house_no,               
    floorno,              
    building,             
    landmark,                
    locality,           
    city,                  
    state,                    
    pincode,             
    coordinates,        
    primary_flag,
    address_type,            
    eff_start_date,                            
    eff_end_date,                              
    is_current
    )
    values (
        hash(SHA1_hex(CONCAT(s.ADDRESS_ID, s.CUSTOMER_ID_FK))),
        s.address_id,
        s.customer_id_fk,
        s.flat_no,
        s.house_no,
        s.floorno,
        s.building,
        s.landmark,
        s.locality,
        s.city,
        s.state,
        s.pincode,
        s.coordinates,
        s.primary_flag,
        s.address_type,
        CURRENT_TIMESTAMP(),
        NULL,
        TRUE
    );

    select * from gold.customer_address_dimension;
    select * from stage_schema.customeraddress;
    copy into stage_schema.customeraddress
from (
    select 
        t.$1::text as addressid,
        t.$2::text as customerid,
        t.$3::text as flatno,
        t.$4::text as houseno,
        t.$5::text as floorno,
        t.$6::text as building,
        t.$7::text as landmark,
        t.$8::text as locality,
        t.$9::text as city,
        t.$10::text as State,
        t.$11::text as Pincode,
        t.$12::text as coordinates,
        t.$13::text as primaryflag,
        t.$14::text as addresstype,
        t.$15::text as createddate,
        t.$16::text as modifieddate,
        metadata$filename as _stg_file_name,
        metadata$file_last_modified as _stg_file_load_ts,
        metadata$file_content_key as _stg_file_md5,
        current_timestamp as _copy_data_ts
    from @stage_schema.csv_stage/delta/customer_address t
)
file_format = (format_name = 'stage_schema.csv_file_format')