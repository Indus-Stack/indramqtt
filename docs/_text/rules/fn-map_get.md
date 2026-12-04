`map_get(<key>, <map>[, <default>])` returns the value at `key` in `map`.

The call takes two or three arguments. `key` must be text and may use
dots to reach nested objects. `map` may be an object or JSON text that
holds an object. A missing key or a null value returns `default` when
given, or null. A non-text key, a non-object map without a default, or
a wrong argument count reads as null.
