`unescape(<text>)` decodes C-style escape sequences in a text value.

The call takes one text argument. It decodes `\\`, `\n`, `\t`, `\r`,
`\b`, `\f`, `\v`, `\'`, `\"`, `\?`, and two-digit hex escapes `\xHH`.
A non-text argument or an unknown or incomplete escape sequence returns
null.
