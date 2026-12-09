`kv_store_del(<key>)` deletes the per-tenant slot for `key`.

The call takes one key. It deletes the entry from the per-tenant namespace map shared by rules in the same tenant namespace (default namespace `"default"`). It returns the removed value. A missing key reads as null. A wrong argument count reads as null. The test entry never deletes: it returns null and keeps the old state.
