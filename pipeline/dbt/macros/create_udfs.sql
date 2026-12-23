/*
Create user defined SQL functions.

This macro should be run with `dbt run-operation create_udfs`.
Another way would be to use the `on-run-start` hook, but it does not play nicely with concurrency.
*/

{% macro create_udfs() %}

{% set sql %}

CREATE SCHEMA IF NOT EXISTS processings;

{{ udf__brevo_import_contacts() }}
{{ udf__check_urls() }}
-- the deduplication left postgres: this drops the function where it still exists.
-- to remove once every database has run it.
DROP FUNCTION IF EXISTS processings.deduplicate;
{{ udf__geocode() }}
-- the phone numbers left postgres: this drops the functions where they still exist.
-- to remove once every database has run it.
DROP FUNCTION IF EXISTS processings.format_phone_number;
DROP FUNCTION IF EXISTS processings.is_french_mobile_phone_number;
{{ udf__score() }}
{{ udf__soliguide_opening_hours() }}
{{ udf__france_travail_opening_hours() }}
{{ udf__reseau_alpha_opening_hours() }}
{{ udf__html_to_markdown() }}
{{ udf__model_validate() }}
{{ udf__html_unescape() }}
-- slugify is not used anymore: this drops the function where it still exists.
-- to remove once every database has run it.
DROP FUNCTION IF EXISTS slugify;

{% endset %}

{% do run_query(sql) %}

{% endmacro %}
