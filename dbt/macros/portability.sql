{#
  Dialect-specific expressions live here, behind adapter.dispatch, so the models stay portable.
  Each macro has a DuckDB, a Snowflake and a Databricks implementation, and no default: a new engine must opt in.
#}

{# The UTC calendar date of a timezone-aware timestamp, whatever the session time zone is. #}
{% macro utc_date(expr) %}
  {{ return(adapter.dispatch('utc_date', 'recon')(expr)) }}
{% endmacro %}

{% macro duckdb__utc_date(expr) %}cast(timezone('UTC', {{ expr }}) as date){% endmacro %}

{% macro snowflake__utc_date(expr) %}cast(convert_timezone('UTC', {{ expr }}) as date){% endmacro %}

{# Databricks (Slice 12): same form as Snowflake; the session's time zone cancels out. #}
{% macro databricks__utc_date(expr) %}cast(convert_timezone('UTC', {{ expr }}) as date){% endmacro %}


{# ISO day of week: Monday = 1 ... Sunday = 7. #}
{% macro iso_dow(expr) %}
  {{ return(adapter.dispatch('iso_dow', 'recon')(expr)) }}
{% endmacro %}

{% macro duckdb__iso_dow(expr) %}isodow({{ expr }}){% endmacro %}

{% macro snowflake__iso_dow(expr) %}dayofweekiso({{ expr }}){% endmacro %}

{% macro databricks__iso_dow(expr) %}extract(dayofweek_iso from {{ expr }}){% endmacro %}


{#
  Strip trailing characters. Spark and Databricks read rtrim(a, b) with the arguments the other way round
  (it returned '' for rtrim('fee_mismatch,chargeback,', ',') on Spark, so multi-problem charges lost their
  problem list), and Snowflake has no TRIM(TRAILING ... FROM ...). So each engine gets its own spelling.
#}
{% macro trim_trailing(expr, chars) %}
  {{ return(adapter.dispatch('trim_trailing', 'recon')(expr, chars)) }}
{% endmacro %}

{% macro duckdb__trim_trailing(expr, chars) %}rtrim({{ expr }}, {{ chars }}){% endmacro %}

{% macro snowflake__trim_trailing(expr, chars) %}rtrim({{ expr }}, {{ chars }}){% endmacro %}

{% macro databricks__trim_trailing(expr, chars) %}trim(trailing {{ chars }} from {{ expr }}){% endmacro %}


{# The as-of date from vars, as a DATE literal. #}
{% macro as_of_date() %}cast('{{ var("as_of") }}' as date){% endmacro %}


{#
  dbt's listagg drops ORDER BY on Spark/Databricks, so the list would come out in any order and parity with
  DuckDB and Snowflake would break. On Databricks only, sort the collected values instead. It supports the one
  form this project uses: ordering by the aggregated column itself. (dispatch in dbt_project.yml puts this
  project first for the dbt namespace; DuckDB and Snowflake still use dbt's own listagg.)
#}
{% macro databricks__listagg(measure, delimiter_text, order_by_clause, limit_num) -%}
  {%- if limit_num -%}{{ exceptions.raise_compiler_error("databricks__listagg: limit_num is not supported") }}{%- endif -%}
  {%- if order_by_clause and (order_by_clause | trim | lower) != ('order by ' ~ (measure | trim | lower)) -%}
    {{ exceptions.raise_compiler_error("databricks__listagg can only order by the aggregated column") }}
  {%- endif -%}
  array_join(array_sort(collect_list({{ measure }})), {{ delimiter_text }})
{%- endmacro %}
