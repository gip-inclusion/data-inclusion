/*
Decode the html entities left by html-escaping a text.

Only the entities produced by html-escaping are handled: `&lt;`, `&gt;`,
`&quot;`, the apostrophe and `&amp;`.

Escapers do not agree on the apostrophe: `&#39;` (markupsafe, jinja),
`&#039;` (php) and `&#x27;` (python, django) are all decoded.

`&amp;` is decoded last, so that an escaped entity (`&amp;lt;`) is decoded
once, not twice.
*/

{% macro udf__html_unescape() %}

DROP FUNCTION IF EXISTS html_unescape;

CREATE OR REPLACE FUNCTION html_unescape(str TEXT)
RETURNS
    TEXT
AS $$
DECLARE
    unescaped TEXT;
BEGIN
    unescaped := REPLACE(str, '&lt;', '<');
    unescaped := REPLACE(unescaped, '&gt;', '>');
    unescaped := REPLACE(unescaped, '&quot;', '"');
    unescaped := REPLACE(unescaped, '&#39;', '''');
    unescaped := REPLACE(unescaped, '&#039;', '''');
    unescaped := REPLACE(unescaped, '&#x27;', '''');
    RETURN REPLACE(unescaped, '&amp;', '&');
END;
$$ LANGUAGE plpgsql IMMUTABLE STRICT;

{% endmacro %}
