`join_to_sql_values_string(<list>)` formats a list of values as comma-separated SQL literals.

The call takes one list argument. Text values are single-quoted with
single quotes doubled, null becomes `NULL`, numbers and booleans stay
unquoted, and nested lists are wrapped in parentheses. Wrong types or
more than 10000 items return null.
