`sprintf_s(<format>, <args>)` formats a list of values into a text value.

The call takes a format text and a list of arguments. It supports `~s`,
`~p`, and `~w` placeholders for values, `~n` for a newline, and `~~` for
a literal tilde. Missing arguments, unknown format specifiers, more than
10000 arguments, or output over 1048576 bytes return null.
