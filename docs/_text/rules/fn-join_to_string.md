`join_to_string(<list>)` or `join_to_string(<separator>, <list>)` joins list items into a text value.

The call takes a list (default separator `", "`) or a text separator
followed by a list. Each item is converted to text. Wrong types, more
than 10000 items, or output over 1048576 bytes return null.
