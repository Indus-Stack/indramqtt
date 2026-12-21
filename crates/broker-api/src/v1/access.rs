//! Login, user, MFA, SSO, API key, audit, AuthN, AuthZ, multi-tenancy, and certificate routes mounted under `/api/v1`.

use axum::routing::{delete, get, post, put};
use axum::Router;

use crate::v5::{
    api_keys, audit, auth, authn_cache, authn_chain, authn_settings, authn_status, authz_cache,
    authz_clients, authz_node_cache, authz_node_status, authz_settings, authz_sources, certs, mfa,
    mt, sso,
};
use crate::ApiState;

/// Unauthenticated login and SSO routes nested under `/api/v1`.
pub(super) fn public_router() -> Router<ApiState> {
    Router::new()
        .route("/login/challenge", post(auth::scram_challenge))
        .route("/login/verify", post(auth::scram_verify))
        .route("/login", post(auth::direct_login))
        .route("/sso/login/:backend", post(sso::login))
        .route("/sso/oidc/callback", get(sso::oidc_callback))
        .route("/sso/running", get(sso::list_running))
        .route("/sso/saml/acs", post(sso::saml_acs))
        .route("/sso/saml/metadata", get(sso::saml_metadata))
        .route("/sso/token_exchange", post(sso::token_exchange))
}

/// Authenticated user, MFA, SSO, API key, audit, AuthN, AuthZ, multi-tenancy, and certificate routes nested under `/api/v1`.
pub(super) fn protected_router() -> Router<ApiState> {
    Router::new()
        .route("/logout", post(auth::logout))
        .route("/current_user", get(auth::current_user))
        .route("/user_scopes", get(auth::user_scopes))
        .route("/users", get(auth::list_users).post(auth::create_user))
        .route(
            "/users/:username",
            delete(auth::delete_user).put(auth::update_user),
        )
        .route(
            "/users/:username/change_pwd",
            put(auth::change_user_password).post(auth::change_user_password),
        )
        .route(
            "/users/:username/mfa",
            post(mfa::enrol).delete(mfa::disable),
        )
        .route(
            "/authentication",
            get(authn_chain::list_authn_chain).post(authn_chain::create_authn_chain),
        )
        .route(
            "/authentication/order",
            put(authn_chain::replace_authn_order),
        )
        .route(
            "/authentication/:id",
            get(authn_chain::get_authn_entry)
                .put(authn_chain::put_authn_entry)
                .delete(authn_chain::delete_authn_entry),
        )
        .route(
            "/authentication/:id/position/:position",
            put(authn_chain::move_authn_position),
        )
        .route(
            "/authentication/:id/status",
            get(authn_status::get_authn_status),
        )
        .route(
            "/authentication/:id/metrics/reset",
            post(authn_status::reset_authn_metrics),
        )
        .route(
            "/authentication/node_cache/status",
            get(authn_cache::node_cache_status),
        )
        .route(
            "/authentication/node_cache/reset",
            post(authn_cache::node_cache_reset),
        )
        .route(
            "/authentication/settings",
            get(authn_settings::get_authn_settings).put(authn_settings::put_authn_settings),
        )
        .route(
            "/authentication/:id/users",
            get(auth::list_authn_users).post(auth::create_authn_user),
        )
        .route(
            "/authentication/:id/users/:user_id",
            get(auth::get_authn_user)
                .put(auth::update_authn_user)
                .delete(auth::delete_authn_user),
        )
        .route(
            "/authentication/:id/import_users",
            post(auth::import_authn_users),
        )
        .route(
            "/authorization/cache",
            delete(authz_cache::clear_authz_cache),
        )
        .route(
            "/authorization/node_cache",
            get(authz_node_cache::get_authz_node_cache).put(authz_node_cache::put_authz_node_cache),
        )
        .route(
            "/authorization/node_cache/reset",
            post(authz_node_cache::reset_authz_node_cache),
        )
        .route(
            "/authorization/node_cache/status",
            get(authz_node_status::get_authz_node_cache_status),
        )
        .route(
            "/authorization/settings",
            get(authz_settings::get_authz_settings).put(authz_settings::put_authz_settings),
        )
        .route(
            "/authorization/sources",
            get(authz_sources::list_authz_sources).post(authz_sources::create_authz_source),
        )
        .route(
            "/authorization/sources/built_in_database/rules",
            get(authz_sources::list_built_in_rules)
                .post(authz_sources::create_built_in_rule)
                .delete(authz_sources::clear_built_in_rules),
        )
        .route(
            "/authorization/sources/built_in_database/rules/all",
            get(authz_sources::list_catch_all_rules)
                .post(authz_sources::replace_catch_all_rules)
                .delete(authz_sources::clear_catch_all_rules),
        )
        .route(
            "/authorization/sources/built_in_database/rules/clients",
            get(authz_clients::list_client_rules).post(authz_clients::create_client_rule),
        )
        .route(
            "/authorization/sources/built_in_database/rules/clients/:clientid",
            get(authz_clients::get_client_rules)
                .put(authz_clients::replace_client_rules)
                .delete(authz_clients::delete_client_rules),
        )
        .route(
            "/authorization/sources/built_in_database/rules/users",
            get(authz_clients::list_user_rules).post(authz_clients::create_user_rule),
        )
        .route(
            "/authorization/sources/built_in_database/rules/users/:username",
            get(authz_clients::get_user_rules)
                .put(authz_clients::replace_user_rules)
                .delete(authz_clients::delete_user_rules),
        )
        .route(
            "/authorization/sources/order",
            put(authz_sources::replace_authz_order),
        )
        .route(
            "/authorization/sources/:type",
            get(authz_sources::get_authz_source)
                .put(authz_sources::put_authz_source)
                .delete(authz_sources::delete_authz_source),
        )
        .route(
            "/authorization/sources/:type/metrics/reset",
            post(authz_sources::reset_authz_source_metrics),
        )
        .route(
            "/authorization/sources/:type/move",
            post(authz_sources::move_authz_source),
        )
        .route(
            "/authorization/sources/:type/status",
            get(authz_sources::get_authz_source_status),
        )
        .route(
            "/authorization/sources/:type/rules",
            get(auth::list_authz_rules).post(auth::create_authz_rule),
        )
        .route(
            "/authorization/sources/:type/rules/:index",
            delete(auth::delete_authz_rule),
        )
        .route("/mt/bulk_delete_ns", delete(mt::bulk_delete_ns))
        .route(
            "/mt/bulk_export_ns_configs",
            post(mt::bulk_export_ns_configs),
        )
        .route("/mt/bulk_import_configs", post(mt::bulk_import_configs))
        .route(
            "/mt/bulk_import_ns_configs",
            post(mt::bulk_import_ns_configs),
        )
        .route("/mt/managed_ns_list", get(mt::list_managed_ns))
        .route(
            "/mt/managed_ns_list_details",
            get(mt::list_managed_ns_details),
        )
        .route("/mt/ns_list", get(mt::list_ns))
        .route("/mt/ns_list_details", get(mt::list_ns_details))
        .route("/mt/ns/:ns", post(mt::create_ns).delete(mt::delete_ns))
        .route("/mt/ns/:ns/client_count", get(mt::ns_client_count))
        .route("/mt/ns/:ns/client_list", get(mt::ns_client_list))
        .route(
            "/mt/ns/:ns/config",
            get(mt::get_ns_config).put(mt::put_ns_config),
        )
        .route("/mt/ns/:ns/kick_all_clients", post(mt::kick_ns_clients))
        .route("/mt/ns/:ns/metrics", get(mt::ns_metrics))
        .route("/certs/global/list", get(certs::list_global_bundles))
        .route(
            "/certs/global/name/:name",
            get(certs::get_global_bundle)
                .post(certs::upload_global_bundle)
                .delete(certs::delete_global_bundle),
        )
        .route("/certs/ns/:namespace/list", get(certs::list_ns_bundles))
        .route(
            "/certs/ns/:namespace/name/:name",
            get(certs::get_ns_bundle)
                .post(certs::upload_ns_bundle)
                .delete(certs::delete_ns_bundle),
        )
        .route("/sso", get(sso::list_sso))
        .route(
            "/sso/:backend",
            get(sso::get_sso_backend)
                .put(sso::put_sso_backend)
                .delete(sso::delete_sso_backend),
        )
        .route("/sso/mfa/setup", post(mfa::setup_route))
        .route("/sso/mfa/setup_info", post(mfa::setup_info_route))
        .route("/sso/mfa/verify", post(mfa::verify_route))
        .route(
            "/api_key",
            get(api_keys::list_api_keys).post(api_keys::create_api_key),
        )
        .route(
            "/api_key/:name",
            get(api_keys::get_api_key)
                .put(api_keys::update_api_key)
                .delete(api_keys::delete_api_key),
        )
        .route("/api_key_scopes", get(api_keys::list_api_key_scopes))
        .route("/audit", get(audit::list_audit))
}
