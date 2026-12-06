create stage delivery_stage;
create file format delivery_csv type=csv skip_header=1
    field_optionally_enclosed_by='"' escape_unenclosed_field=none
    empty_field_as_null=false error_on_column_count_mismatch=true;

create table report_dates (event_date date not null);
create table unaffected_order_keys (order_id varchar not null, event_date date not null);
create table staged_input_log (
    attempt varchar, event_date date, dataset varchar, source_sequence number,
    declared_arrival timestamp_tz, source_checksum varchar, staged_rows number,
    logged_at timestamp_tz default current_timestamp()
);
create table release_log (
    release_id varchar not null, input_signature varchar not null,
    release_reason varchar not null, published_at timestamp_tz default current_timestamp()
);
create table report_pointer (release_id varchar not null);
create table report_revisions (
    release_id varchar not null, event_date date, order_count number, expected_brl number(38,2),
    recorded_brl number(38,2), eligible_brl number(38,2), signed_difference_brl number(38,2),
    unexplained_brl number(38,2), unexplained_orders number
);
create view published_daily as
    select r.* from report_revisions r join report_pointer p on r.release_id = p.release_id;
