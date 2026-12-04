`rtrim(<text>[, <chars>])` removes trailing whitespace or specified characters from a text value.

The call takes one or two arguments. With one argument, it removes
trailing whitespace from a text value. With two arguments, it removes
any trailing characters present in the second argument. Wrong types
return null. The engine rewrites `rtrim` to `std_rtrim` before it parses
the SQL text.
