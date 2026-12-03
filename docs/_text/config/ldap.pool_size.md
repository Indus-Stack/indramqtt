`ldap.pool_size` bounds the number of concurrent directory authentications. The default is `8`, and the allowed range is `1` to `32`. Exhausting the pool fails closed rather than stalling accepts.
