`kv_store_put(<key>, <value>)` writes the per-tenant slot for `key`.

The call takes one key and one value. It writes the per-tenant namespace map shared by rules in the same tenant namespace (default namespace `"default"`). It returns the stored value.

A key longer than 4096 characters reads as null. A wrong argument count reads as null. The test entry never writes: it returns null and keeps the old state. Each tenant map holds 10 000 entries at most; a put past the cap returns null.
