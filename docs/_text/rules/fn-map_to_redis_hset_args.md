`map_to_redis_hset_args(<map>)` converts a map or JSON object text into a Redis HSET argument list.

The call takes one object or JSON object text. It returns a list starting
with `"map_to_redis_hset_args"` followed by alternating key and
stringified value elements. Empty keys and null values are skipped, and
floats use up to six decimals. Wrong types or more than 10000 output
elements return null.
