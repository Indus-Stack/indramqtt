use super::*;
use broker_api::ApiState;
use broker_config::schema::ListenersConf;
use std::sync::Arc;
use std::thread;

#[test]
fn startup_lock_helper_recovers_when_api_listeners_poisoned() {
    let shared = Shared::new();
    let lock = Arc::clone(&shared.api_listeners);
    let handle = thread::spawn(move || {
        let _guard = lock.write().unwrap();
        panic!("intentional panic to poison api_listeners write lock");
    });
    let _ = handle.join();
    assert!(shared.api_listeners.is_poisoned());

    let mut listeners = ListenersConf::default();
    listeners.api.bind = "127.0.0.1:18083".to_string();
    let layered = broker_config::load_layered_with_env(
        std::path::Path::new(""),
        &[],
        &broker_config::CliOverrides::default(),
    )
    .expect("load layered defaults");

    update_startup_locks(&shared, listeners, layered);

    let guard = match shared.api_listeners.read() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    };
    assert!(guard.is_some());
    assert_eq!(guard.as_ref().unwrap().api.bind, "127.0.0.1:18083");
}

#[test]
fn startup_lock_helper_recovers_when_api_startup_config_poisoned() {
    let shared = Shared::new();
    let lock = Arc::clone(&shared.api_startup_config);
    let handle = thread::spawn(move || {
        let _guard = lock.write().unwrap();
        panic!("intentional panic to poison api_startup_config write lock");
    });
    let _ = handle.join();
    assert!(shared.api_startup_config.is_poisoned());

    let listeners = ListenersConf::default();
    let layered = broker_config::load_layered_with_env(
        std::path::Path::new(""),
        &[],
        &broker_config::CliOverrides::default(),
    )
    .expect("load layered defaults");

    update_startup_locks(&shared, listeners, layered);

    let guard = match shared.api_startup_config.read() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    };
    assert!(guard.is_some());
}

#[test]
fn management_setup_helper_recovers_when_api_listeners_poisoned() {
    let shared = Shared::new();
    let mut listeners = ListenersConf::default();
    listeners.api.bind = "127.0.0.1:28083".to_string();
    *shared.api_listeners.write().unwrap() = Some(Arc::new(listeners));

    let lock = Arc::clone(&shared.api_listeners);
    let handle = thread::spawn(move || {
        let _guard = lock.write().unwrap();
        panic!("intentional panic to poison api_listeners read lock");
    });
    let _ = handle.join();
    assert!(shared.api_listeners.is_poisoned());

    let mut state = ApiState::standalone(shared.engine.clone());
    copy_startup_locks_to_api_state(&shared, &mut state);
    assert_eq!(state.listeners.api.bind, "127.0.0.1:28083");
}

#[test]
fn management_setup_helper_recovers_when_api_startup_config_poisoned() {
    let shared = Shared::new();
    let layered = broker_config::load_layered_with_env(
        std::path::Path::new(""),
        &[],
        &broker_config::CliOverrides::default(),
    )
    .expect("load layered defaults");
    *shared.api_startup_config.write().unwrap() = Some(Arc::new(layered));

    let lock = Arc::clone(&shared.api_startup_config);
    let handle = thread::spawn(move || {
        let _guard = lock.write().unwrap();
        panic!("intentional panic to poison api_startup_config read lock");
    });
    let _ = handle.join();
    assert!(shared.api_startup_config.is_poisoned());

    let mut state = ApiState::standalone(shared.engine.clone());
    copy_startup_locks_to_api_state(&shared, &mut state);

    let startup = match state.startup_config.read() {
        Ok(guard) => guard.clone(),
        Err(poisoned) => poisoned.into_inner().clone(),
    };
    assert!(startup.is_some());
}

#[test]
fn management_setup_helper_recovers_when_state_startup_config_poisoned() {
    let shared = Shared::new();
    let layered = broker_config::load_layered_with_env(
        std::path::Path::new(""),
        &[],
        &broker_config::CliOverrides::default(),
    )
    .expect("load layered defaults");
    *shared.api_startup_config.write().unwrap() = Some(Arc::new(layered));

    let mut state = ApiState::standalone(shared.engine.clone());
    let lock = Arc::clone(&state.startup_config);
    let handle = thread::spawn(move || {
        let _guard = lock.write().unwrap();
        panic!("intentional panic to poison state.startup_config write lock");
    });
    let _ = handle.join();
    assert!(state.startup_config.is_poisoned());

    copy_startup_locks_to_api_state(&shared, &mut state);

    let startup = match state.startup_config.read() {
        Ok(guard) => guard.clone(),
        Err(poisoned) => poisoned.into_inner().clone(),
    };
    assert!(startup.is_some());
}

#[test]
fn corrupt_registry_fallback_recovers_safely() {
    let scratch_dir = std::env::temp_dir().join(format!(
        "indramqtt-test-corrupt-registry-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    std::fs::create_dir_all(&scratch_dir).expect("create test scratch dir");
    let state_file = scratch_dir.join("state.toml");
    std::fs::write(&state_file, b"corrupt toml content [[[\ninvalid = =")
        .expect("write corrupt state");

    let registry = load_defaults_registry_fallback(&scratch_dir);
    assert_ne!(registry.dir(), scratch_dir);
    let _ = std::fs::remove_dir_all(&scratch_dir);
}
