`std_rtrim(<text>[, <chars>])` removes trailing whitespace or specified characters from a text value.

This is the internal name of `rtrim`. The broker rewrites SQL text that
names `rtrim` to `std_rtrim` before it parses the query. Wrong types
return null.
