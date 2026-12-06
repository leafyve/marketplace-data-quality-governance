create table if not exists runs (
    run_id varchar primary key, dataset_origin varchar, status varchar not null,
    started_at timestamptz not null, finished_at timestamptz, release_id varchar,
    affected_dates date[], detail varchar, build_dates date[]
);
create table if not exists deliveries (
    delivery_id varchar primary key, event_date date not null, dataset varchar not null,
    sequence integer not null, arrived_at timestamptz not null, origin varchar not null,
    filename varchar not null, checksum varchar not null, row_count bigint, payload blob not null
);
create table if not exists run_inputs (
    run_id varchar, delivery_id varchar, disposition varchar not null, observed_arrived_at timestamptz not null,
    primary key (run_id, delivery_id)
);
create table if not exists source_sequences (origin varchar, event_date date, dataset varchar, sequence integer, checksum varchar, primary key (origin, event_date, dataset, sequence));
create table if not exists source_heads (
    event_date date, dataset varchar, delivery_id varchar not null,
    primary key (event_date, dataset)
);
create table if not exists source_order_keys (
    order_id varchar primary key, event_date date not null
);
create table if not exists releases (
    release_id varchar primary key, run_id varchar not null, published_at timestamptz not null,
    parent_release_id varchar, rollback_target varchar, actor varchar not null, reason varchar not null,
    kpi_version varchar not null
);
create table if not exists release_partitions (
    release_id varchar, event_date date, data_release_id varchar not null, input_signature varchar not null, input_ids varchar[] not null,
    primary key (release_id, event_date)
);
create table if not exists report_pointer (
    singleton boolean primary key check(singleton), release_id varchar not null
);
create table if not exists daily_revisions (
    data_release_id varchar, event_date date, order_count bigint, expected_brl decimal(38,2),
    recorded_brl decimal(38,2), eligible_brl decimal(38,2), signed_difference_brl decimal(38,2),
    unexplained_brl decimal(38,2), unexplained_orders bigint,
    primary key (data_release_id, event_date)
);
create table if not exists order_revisions (
    data_release_id varchar, event_date date, order_id varchar, order_status varchar,
    item_rows bigint, payment_rows bigint, expected_brl decimal(38,2),
    recorded_brl decimal(38,2), difference_brl decimal(38,2), reconciliation_status varchar,
    primary key (data_release_id, event_date, order_id)
);
create table if not exists findings (
    finding_id varchar primary key, run_id varchar not null, rule_id varchar not null,
    severity varchar not null, owner varchar not null, event_date date not null,
    dataset varchar not null, batch varchar not null, affected_report varchar not null,
    failing_count bigint not null, examples json not null, observed_at timestamptz not null
);
create table if not exists issues (
    issue_id varchar primary key, rule_id varchar not null, severity varchar not null,
    owner varchar not null, event_date date not null, dataset varchar not null,
    status varchar not null, opened_at timestamptz not null, updated_at timestamptz not null,
    first_finding_id varchar not null, latest_finding_id varchar not null,
    resolution_run_id varchar, resolution_release_id varchar
);
create table if not exists issue_events (
    issue_id varchar not null, at_time timestamptz not null, status varchar not null,
    run_id varchar not null, evidence_id varchar not null
);
create table if not exists dbt_metadata (
    run_id varchar not null, unique_id varchar not null, resource_type varchar not null,
    name varchar not null, description varchar, dependencies json not null,
    metadata json not null, execution_status varchar, failures bigint,
    primary key (run_id, unique_id)
);
create or replace view published_daily as
select d.*, p.release_id, r.kpi_version,
    case when r.kpi_version = 'v2' then d.eligible_brl else d.recorded_brl end as payments_kpi_brl
from report_pointer p
join releases r using (release_id)
join release_partitions m using (release_id)
join daily_revisions d on d.data_release_id = m.data_release_id and d.event_date = m.event_date;
create or replace view published_reconciliation as
select o.*, p.release_id
from report_pointer p
join release_partitions m using (release_id)
join order_revisions o on o.data_release_id = m.data_release_id and o.event_date = m.event_date;
create or replace view incident_queue as
select i.*, f.batch, f.affected_report, f.failing_count, f.examples
from issues i join findings f on i.latest_finding_id = f.finding_id;


