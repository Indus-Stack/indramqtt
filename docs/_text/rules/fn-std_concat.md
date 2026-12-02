`std_concat(<list>)` or `std_concat(<a>, <b>)` joins values into one text value.

This is the internal name of `concat`. The broker rewrites SQL text that
names `concat` to `std_concat` before it parses the query. A null input
in the two-argument form or a non-list in the one-argument form returns
null.
