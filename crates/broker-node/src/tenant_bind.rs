use crate::native::refuse_reserved_tenant_bind;
use crate::{bind_tenant_for_req, refusal_for_req, v5_props, BindRequest, Shared};
use broker_session::tenant::{parse_username_prefix, TenantAssignError};
use brokerlink::BrokerFrame;

fn bind_refusal(
    shared: &Shared,
    frame: &BrokerFrame,
    req: &BindRequest,
    rc: u8,
) -> Option<BrokerFrame> {
    let alias_max = shared.sessions.max_topic_alias();
    let recv_max = v5_props::advertised_receive_maximum(
        shared
            .sessions
            .max_awaiting_rel()
            .min(u32::from(shared.quota.receive_maximum())),
    );
    let server_max_pkt = shared.sessions.max_packet_size();
    Some(refusal_for_req(
        frame,
        req,
        rc,
        recv_max,
        alias_max,
        server_max_pkt,
    ))
}

/// Resolve the tenant for a bind request, returning a refusal frame on
/// invalid username prefix or reserved tenant namespace.
pub(crate) fn resolve_bind_tenant_or_refuse(
    shared: &Shared,
    frame: &BrokerFrame,
    req: &BindRequest,
    kerberos_principal: Option<&str>,
    acquired_slot_user: &mut Option<(String, String)>,
) -> Result<String, Option<BrokerFrame>> {
    match bind_tenant_for_req(shared, req, kerberos_principal) {
        Ok(tenant) => Ok(tenant),
        Err(TenantAssignError::InvalidUsernamePrefix) => {
            if let Some((slot_tenant, slot_user)) = acquired_slot_user.take() {
                shared.quota.release_connection(&slot_tenant, &slot_user);
            }
            shared.metrics.inc_auth_failures();
            Err(bind_refusal(shared, frame, req, 0x86))
        }
        Err(TenantAssignError::ReservedNamespace(_)) => {
            let slot = acquired_slot_user.take();
            Err(refuse_reserved_tenant_bind(shared, frame, req, slot))
        }
    }
}

/// Resolve both the initial tenant and the local authentication username
/// for a bind request.
pub(crate) fn resolve_bind_tenant_and_user(
    shared: &Shared,
    frame: &BrokerFrame,
    req: &BindRequest,
    prefix_mode: bool,
) -> Result<(String, Option<String>), Option<BrokerFrame>> {
    let tenant = resolve_bind_tenant_or_refuse(shared, frame, req, None, &mut None)?;
    if !prefix_mode {
        return Ok((tenant, req.username.clone()));
    }
    match req.username.as_deref().and_then(parse_username_prefix) {
        Some((_, local_user)) => Ok((tenant, Some(local_user.to_string()))),
        None => {
            shared.metrics.inc_auth_failures();
            Err(bind_refusal(shared, frame, req, 0x86))
        }
    }
}
