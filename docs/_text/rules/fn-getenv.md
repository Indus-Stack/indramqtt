`getenv(<name>)` returns a process environment value only when its name is
listed in the broker operator's comma-separated
`INDRAMQTT_RULE_GETENV_ALLOWLIST` environment variable. The allowlist is
loaded on the first rule evaluation and then cached; by default no names are
exposed to rules.
Every tenant that can run rules can read allowlisted values. Only add
non-secret names intended for all such tenants.

The call takes one name. A name outside the allowlist reads as null. An
allowlisted but missing variable reads as empty text. A name longer than
4096 characters, a non-text name, or a wrong argument count reads as null.
