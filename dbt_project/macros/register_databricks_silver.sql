{#
  run-operation (Databricks target only, ADR-0012): copy the Spark-written Silver Delta tables into
  Unity Catalog. The lakehouse jobs write path-addressed Delta tables on a Unity Catalog volume
  (/Volumes/<catalog>/<schema>/delta/silver/<table>); Unity Catalog cannot register external tables
  on volume paths, so the dbt `silver` source (lakehouse_dev.silver.<table>) is a managed snapshot
  made with
      CREATE OR REPLACE TABLE <catalog>.silver.<t> AS SELECT * FROM delta.`<root>/<t>`
  Run it after the Silver jobs and before `dbt build` (re-run to refresh):

    dbt run-operation register_databricks_silver --target databricks --profiles-dir profiles \
        --args '{tables: [orders, products]}'

  `tables` (default: every table of the `silver` source) lets you copy only the Silver tables that
  exist in the volume. Root: var('databricks_silver_root'), default
  /Volumes/<target.catalog>/bronze/delta/silver. Names and root are validated before any SQL is
  rendered, so an argument cannot inject SQL. Refuses to run on any other adapter.
#}
{% macro register_databricks_silver(tables=none) %}
  {%- if target.type != 'databricks' -%}
    {{ exceptions.raise_compiler_error("register_databricks_silver runs on the databricks target only (target.type is '" ~ target.type ~ "')") }}
  {%- endif -%}
  {%- set root = (var('databricks_silver_root', '/Volumes/' ~ target.catalog ~ '/bronze/delta/silver') | string).rstrip('/') -%}
  {%- if not modules.re.match('^/Volumes(/[A-Za-z0-9_.-]+){4,8}\Z', root) -%}
    {{ exceptions.raise_compiler_error("register_databricks_silver: invalid databricks_silver_root '" ~ root ~ "'") }}
  {%- endif -%}
  {%- set known = [] -%}
  {%- for node in graph.sources.values() | selectattr('source_name', 'equalto', 'silver') | sort(attribute='name') -%}
    {%- do known.append(node) -%}
  {%- endfor -%}
  {%- if known | length == 0 -%}
    {{ exceptions.raise_compiler_error("register_databricks_silver: no tables found in source 'silver'") }}
  {%- endif -%}
  {%- set selected = [] -%}
  {%- for node in known -%}
    {%- if tables is none or node.name in tables -%}
      {%- do selected.append(node) -%}
    {%- endif -%}
  {%- endfor -%}
  {%- if selected | length == 0 -%}
    {{ exceptions.raise_compiler_error("register_databricks_silver: none of the requested tables is in source 'silver'") }}
  {%- endif -%}
  {%- for node in selected -%}
    {%- if not modules.re.match('^[a-z][a-z0-9_]{0,63}\Z', node.name) or not modules.re.match('^[a-z][a-z0-9_]{0,63}\Z', node.schema) or not modules.re.match('^[a-z][a-z0-9_]{0,63}\Z', target.catalog) -%}
      {{ exceptions.raise_compiler_error("register_databricks_silver: invalid name '" ~ node.schema ~ "." ~ node.name ~ "'") }}
    {%- endif -%}
    {%- call statement('register_' ~ node.name, fetch_result=False, auto_begin=False) -%}
      create or replace table {{ target.catalog }}.{{ node.schema }}.{{ node.name }}
      as select * from delta.`{{ root }}/{{ node.name }}`
    {%- endcall -%}
    {{ log('copied ' ~ root ~ '/' ~ node.name ~ ' -> ' ~ target.catalog ~ '.' ~ node.schema ~ '.' ~ node.name, info=True) }}
  {%- endfor -%}
{% endmacro %}
