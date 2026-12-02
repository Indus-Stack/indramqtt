`concat(<list>)` or `concat(<a>, <b>)` joins values into one text value.

The call takes one list argument or two non-null scalar arguments. Each
item is converted to text and joined without a separator. A null argument
in the two-argument form, a non-list in the one-argument form, more than
10000 list items, or output over 1048576 bytes returns null. The engine
rewrites `concat` to `std_concat` before it parses the SQL text.
