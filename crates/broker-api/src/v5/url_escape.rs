//! Percent-encoding helpers for connector URL credentials and query components.

/// Percent-encode `username` and optional `password` via `reqwest::Url`.
pub(crate) fn encode_userinfo(
    username: &str,
    password: Option<&str>,
) -> Result<(String, Option<String>), String> {
    let mut url = reqwest::Url::parse("http://placeholder")
        .map_err(|err| format!("url_escape internal parse error: {err}"))?;
    let escaped_user = username.replace('%', "%25");
    let escaped_pass = password.map(|p| p.replace('%', "%25"));
    url.set_username(&escaped_user)
        .map_err(|()| "cannot encode url username".to_string())?;
    url.set_password(escaped_pass.as_deref())
        .map_err(|()| "cannot encode url password".to_string())?;
    Ok((
        url.username().to_string(),
        url.password().map(str::to_string),
    ))
}

/// Apply percent-encoded `username` and `password` to `raw_url`.
///
/// Uses `reqwest::Url::set_username` / `set_password` directly when
/// `raw_url` parses as a single-host URL, and falls back to
/// `encode_userinfo` when multi-host authorities (such as replica-set
/// seed lists) are present.
pub(crate) fn apply_credentials(
    raw_url: &str,
    username: Option<&str>,
    password: Option<&str>,
) -> Result<String, String> {
    if username.is_none() && password.is_none() {
        return Ok(raw_url.to_string());
    }
    if let Ok(mut url) = reqwest::Url::parse(raw_url) {
        if url.username().is_empty() && url.password().is_none() {
            let escaped_user = username.unwrap_or("").replace('%', "%25");
            let escaped_pass = password.map(|p| p.replace('%', "%25"));
            url.set_username(&escaped_user)
                .map_err(|()| "cannot encode url username".to_string())?;
            url.set_password(escaped_pass.as_deref())
                .map_err(|()| "cannot encode url password".to_string())?;
            return Ok(url.to_string());
        }
        return Ok(raw_url.to_string());
    }
    let Some(scheme_end) = raw_url.find("://") else {
        return Err(format!("invalid url without scheme: {raw_url:?}"));
    };
    let (prefix, rest) = raw_url.split_at(scheme_end + 3);
    let authority = rest.split(['/', '?']).next().unwrap_or(rest);
    if authority.contains('@') {
        return Ok(raw_url.to_string());
    }
    let (enc_user, enc_pass) = encode_userinfo(username.unwrap_or(""), password)?;
    let mut out = String::from(prefix);
    out.push_str(&enc_user);
    if let Some(pass) = enc_pass {
        out.push(':');
        out.push_str(&pass);
    }
    out.push('@');
    out.push_str(rest);
    Ok(out)
}

/// Percent-encode a single query parameter value using `reqwest::Url`.
#[cfg_attr(not(feature = "mongodb"), allow(dead_code))]
pub(crate) fn encode_query_component(value: &str) -> String {
    let Ok(mut url) = reqwest::Url::parse("http://localhost") else {
        return String::new();
    };
    url.query_pairs_mut().append_pair("k", value);
    url.query()
        .and_then(|q| q.strip_prefix("k="))
        .unwrap_or_default()
        .to_string()
}
