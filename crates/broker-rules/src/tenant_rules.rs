use crate::{split_into_connector, RuleAction, RuleEngineError};
use broker_config::{canonical_rule_tenant, v5_action_sink_id, v5_action_sink_key, FullSnapshot};
use broker_connectors::ConnectorManager;
use std::sync::Arc;

/// Validate that non-default tenant rules only forward to connectors
/// belonging to the same tenant. `default` tenant is always allowed.
pub fn validate_rule_action_tenants(
    connectors: &Arc<ConnectorManager>,
    tenant: &str,
    actions: &[RuleAction],
) -> Result<(), RuleEngineError> {
    if tenant == "default" {
        return Ok(());
    }
    for action in actions {
        if let RuleAction::ForwardConnector { connector_id } = action {
            if connectors.tenant_of(connector_id).as_deref() != Some(tenant) {
                return Err(RuleEngineError::InvalidRule(format!(
                    "rule tenant {tenant:?} cannot forward to connector {connector_id:?}"
                )));
            }
        }
    }
    Ok(())
}

/// Validate that non-default tenant rules only forward to actions or
/// connectors belonging to the same tenant in the snapshot.
pub fn validate_snapshot_rule_tenants(
    rules: &broker_config::RulesConf,
    actions: &broker_config::ActionsConf,
    connectors: &broker_config::ConnectorsConf,
) -> Result<(), RuleEngineError> {
    for entry in &rules.rules {
        let tenant = canonical_rule_tenant(&entry.tenant);
        if tenant == "default" {
            continue;
        }
        let mut target_ids: Vec<String> = entry
            .actions
            .iter()
            .filter_map(|action| match action {
                broker_config::RuleActionEntry::ForwardConnector { connector_id } => {
                    Some(connector_id.clone())
                }
                _ => None,
            })
            .collect();
        if let Some(sql) = &entry.sql_query {
            if let Some(connector_id) = split_into_connector(sql)?.1 {
                target_ids.push(connector_id);
            }
        }
        for target_id in target_ids {
            let action_lookup = v5_action_sink_id(&target_id).unwrap_or(&target_id);
            let action_ok = actions.actions.iter().any(|action| {
                action.id == action_lookup && canonical_rule_tenant(&action.tenant) == tenant
            });
            let connector_ok = connectors
                .connectors
                .iter()
                .any(|conn| conn.id == target_id && canonical_rule_tenant(&conn.tenant) == tenant);
            if !action_ok && !connector_ok {
                return Err(RuleEngineError::InvalidRule(format!(
                    "rule tenant {tenant:?} cannot forward to connector {target_id:?}"
                )));
            }
        }
    }
    Ok(())
}

/// Validate snapshot rule tenants, then bind each snapshot action and
/// connector to its tenant on the connector manager.
pub fn bind_snapshot_tenants(
    connectors: &Arc<ConnectorManager>,
    snapshot: &FullSnapshot,
) -> Result<(), RuleEngineError> {
    validate_snapshot_rule_tenants(&snapshot.rules, &snapshot.actions, &snapshot.connectors)?;
    for action in &snapshot.actions.actions {
        let key = v5_action_sink_key(&action.id);
        let tenant = canonical_rule_tenant(&action.tenant);
        connectors.set_tenant(key, tenant);
    }
    for connector in &snapshot.connectors.connectors {
        let tenant = canonical_rule_tenant(&connector.tenant);
        connectors.set_tenant(&connector.id, tenant);
    }
    Ok(())
}
