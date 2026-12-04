`jq(<program>, <document>[, <timeout_ms>])` extracts values from a JSON document using a dot-path expression.

The call takes a path program, a JSON value or JSON text, and an
optional timeout in milliseconds from 1 to 3600000 (default 10000). It
supports `.` and `.a.b` dot paths up to 64 segments and returns a list of
matches or an empty list when unmatched. Invalid JSON, out-of-range
timeouts, or exceeded limits return null.
