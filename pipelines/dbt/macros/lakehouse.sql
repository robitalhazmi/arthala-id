{% macro lakehouse_bucket() -%}
  {{ return(env_var('R2_BUCKET', var('r2_bucket', 'arthala-lakehouse'))) }}
{%- endmacro %}


{% macro use_s3_lakehouse() -%}
  {% set mode = var('source_mode', env_var('DBT_SOURCE_MODE', 'auto')) %}
  {% set app_env = env_var('APP_ENV', 'local') %}
  {% if target.name == 'prod' or mode == 's3' %}
    {{ return(true) }}
  {% elif app_env == 'ci' or mode == 'seeds' %}
    {{ return(false) }}
  {% elif execute %}
    {% set probe_uri = 's3://' ~ lakehouse_bucket() ~ '/bronze/idx_ohlcv/*/*.parquet' %}
    {{ return(adapter.location_exists(probe_uri)) }}
  {% else %}
    {{ return(false) }}
  {% endif %}
{%- endmacro %}


{% macro resolve_seed_csv_path(seed_csv_name) -%}
  {% if execute and not adapter.location_exists('seeds/' ~ seed_csv_name) and adapter.location_exists('pipelines/dbt/seeds/' ~ seed_csv_name) %}
    {{ return('pipelines/dbt/seeds/' ~ seed_csv_name) }}
  {% else %}
    {{ return('seeds/' ~ seed_csv_name) }}
  {% endif %}
{%- endmacro %}


{% macro read_bronze_source(s3_glob_suffix, seed_csv_name, required_in_prod=true) -%}
  {% set csv_path = resolve_seed_csv_path(seed_csv_name) %}
  {% if use_s3_lakehouse() %}
    {% set uri = 's3://' ~ lakehouse_bucket() ~ '/' ~ s3_glob_suffix %}
    {% if not execute or required_in_prod or adapter.location_exists(uri) %}
      (select * from read_parquet('{{ uri }}', hive_partitioning = false, union_by_name = true))
    {% else %}
      (select * from read_csv('{{ csv_path }}', header = true, auto_detect = true) where 1 = 0)
    {% endif %}
  {% else %}
    (select * from read_csv('{{ csv_path }}', header = true, auto_detect = true))
  {% endif %}
{%- endmacro %}


{% macro export_lakehouse_parquet(rel_prefix, partition_type='single') -%}
  {% if not execute %}
    {{ return('SELECT 1') }}
  {% endif %}

  {% set s3_active = use_s3_lakehouse() %}
  {% set local_root = var('local_export_root', '') %}

  {% if s3_active %}
    {% set base_uri = 's3://' ~ lakehouse_bucket() %}
  {% elif local_root != '' %}
    {% set base_uri = local_root.rstrip('/') %}
  {% else %}
    {{ return('SELECT 1') }}
  {% endif %}

  {% set statements = [] %}

  {% if partition_type == 'single' %}
    {% do statements.append(
      "COPY (SELECT * FROM " ~ this ~ ") TO '" ~ base_uri ~ "/" ~ rel_prefix ~ "/latest.parquet' (FORMAT PARQUET, COMPRESSION SNAPPY)"
    ) %}

  {% elif partition_type == 'year_month' %}
    {% set parts = run_query("SELECT DISTINCT year, month FROM " ~ this ~ " WHERE year IS NOT NULL AND month IS NOT NULL ORDER BY year, month") %}
    {% for row in parts.rows %}
      {% set yr = row[0] %}
      {% set mo = row[1] %}
      {% do statements.append(
        "COPY (SELECT * FROM " ~ this ~ " WHERE year = " ~ yr ~ " AND month = '" ~ mo ~ "') TO '" ~ base_uri ~ "/" ~ rel_prefix ~ "/year=" ~ yr ~ "/month=" ~ mo ~ "/data.parquet' (FORMAT PARQUET, COMPRESSION SNAPPY)"
      ) %}
    {% endfor %}

  {% elif partition_type == 'fiscal_year' %}
    {% set parts = run_query("SELECT DISTINCT fiscal_year FROM " ~ this ~ " WHERE fiscal_year IS NOT NULL ORDER BY fiscal_year") %}
    {% for row in parts.rows %}
      {% set fy = row[0] %}
      {% do statements.append(
        "COPY (SELECT * FROM " ~ this ~ " WHERE fiscal_year = " ~ fy ~ ") TO '" ~ base_uri ~ "/" ~ rel_prefix ~ "/fiscal_year=" ~ fy ~ "/data.parquet' (FORMAT PARQUET, COMPRESSION SNAPPY)"
      ) %}
    {% endfor %}

  {% elif partition_type == 'year' %}
    {% set parts = run_query("SELECT DISTINCT year FROM " ~ this ~ " WHERE year IS NOT NULL ORDER BY year") %}
    {% for row in parts.rows %}
      {% set yr = row[0] %}
      {% do statements.append(
        "COPY (SELECT * FROM " ~ this ~ " WHERE year = " ~ yr ~ ") TO '" ~ base_uri ~ "/" ~ rel_prefix ~ "/year=" ~ yr ~ "/data.parquet' (FORMAT PARQUET, COMPRESSION SNAPPY)"
      ) %}
    {% endfor %}

  {% elif partition_type == 'dt' %}
    {% set parts = run_query("SELECT DISTINCT strftime(as_of_date, '%Y-%m-%d') AS dt_str FROM " ~ this ~ " WHERE as_of_date IS NOT NULL ORDER BY dt_str") %}
    {% for row in parts.rows %}
      {% set dt_str = row[0] %}
      {% do statements.append(
        "COPY (SELECT * FROM " ~ this ~ " WHERE strftime(as_of_date, '%Y-%m-%d') = '" ~ dt_str ~ "') TO '" ~ base_uri ~ "/" ~ rel_prefix ~ "/dt=" ~ dt_str ~ "/data.parquet' (FORMAT PARQUET, COMPRESSION SNAPPY)"
      ) %}
    {% endfor %}
  {% endif %}

  {% if statements | length == 0 %}
    {{ return('SELECT 1') }}
  {% endif %}

  {{ return(statements | join(';\n')) }}
{%- endmacro %}
