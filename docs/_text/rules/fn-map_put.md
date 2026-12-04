`map_put(<key>, <value>, <map>)` returns a copy of `map` with `key` set to `value`.

The call takes three arguments. `key` must be text and may use dots to
create or update nested objects. `map` may be an object or JSON text
that holds an object. A non-text key, a non-object map, a map at the
10,000-entry limit, or a wrong argument count reads as null.
