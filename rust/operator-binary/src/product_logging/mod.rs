use std::fmt::Display;

use indoc::formatdoc;
use stackable_operator::{
    k8s_openapi::api::core::v1::{Container, EnvVar},
    memory::BinaryMultiple,
    product_logging::{
        self,
        spec::{ContainerLogConfig, ContainerLogConfigChoice, Logging},
    },
    utils::COMMON_BASH_TRAP_FUNCTIONS,
};

use crate::crd::constants::{MAX_SPARK_LOG_FILES_SIZE, VOLUME_MOUNT_PATH_LOG};

pub const LOG_FILE: &str = "spark.log4j2.xml";

const CONSOLE_CONVERSION_PATTERN: &str = "%d{ISO8601} %p [%t] %c - %m%n";

/// The static Vector agent configuration (`vector.yaml`).
///
/// Cluster/role/role-group/namespace metadata and the file-log level are injected at runtime via
/// the env vars set on the Vector sidecar container (`${CLUSTER_NAME}`, `${ROLE_NAME}`,
/// `${ROLE_GROUP_NAME}`, `${NAMESPACE}`, `${VECTOR_FILE_LOG_LEVEL}`, `${VECTOR_AGGREGATOR_ADDRESS}`,
/// …), so this file is role-group-agnostic.
const VECTOR_CONFIG: &str = include_str!("vector.yaml");

/// Returns the Vector agent config (`vector.yaml`) content.
pub fn vector_config_file_content() -> String {
    VECTOR_CONFIG.to_owned()
}

// Bounds how long an unreachable aggregator can delay the end of the Pod (Vector default: 60 s).
const VECTOR_GRACEFUL_SHUTDOWN_LIMIT_SECS: &str = "10";

/// Makes the container from `vector_container` a native sidecar, which the kubelet stops after the
/// main container exited, also if it never wrote the shutdown file (e.g. after an OOM kill).
pub fn into_native_sidecar(mut vector: Container) -> Container {
    vector.restart_policy = Some("Always".to_owned());
    // Stops only on the kubelet's SIGTERM, which `wait_for_termination` forwards to Vector. The
    // shutdown file is ignored, because a native sidecar that exits while the main container runs
    // is restarted. If Vector dies, the script exits and the kubelet restarts it.
    vector.args = Some(vec![formatdoc! {"
        {COMMON_BASH_TRAP_FUNCTIONS}
        mkdir --parents \"$DATA_DIR\"
        prepare_signal_handlers
        /stackable/bin/vector-with-env-var-interpolation &
        wait_for_termination $!"
    }]);
    vector.env.get_or_insert_with(Vec::new).push(EnvVar {
        name: "VECTOR_GRACEFUL_SHUTDOWN_LIMIT_SECS".to_owned(),
        value: Some(VECTOR_GRACEFUL_SHUTDOWN_LIMIT_SECS.to_owned()),
        ..EnvVar::default()
    });
    vector
}

/// Renders the `log4j2.properties` content for the given main container, if it uses the operator's
/// automatic logging configuration.
///
/// Returns `None` when the container references a custom log ConfigMap (or has no log config), in
/// which case no `log4j2.properties` should be added to the rolegroup `ConfigMap`.
pub fn build_log4j2<C>(logging: &Logging<C>, main_container: C) -> Option<String>
where
    C: Clone + Ord + Display,
{
    match logging.containers.get(&main_container) {
        Some(ContainerLogConfig {
            choice: Some(ContainerLogConfigChoice::Automatic(log_config)),
        }) => Some(product_logging::framework::create_log4j2_config(
            &format!("{VOLUME_MOUNT_PATH_LOG}/{main_container}"),
            LOG_FILE,
            MAX_SPARK_LOG_FILES_SIZE
                .scale_to(BinaryMultiple::Mebi)
                .floor()
                .value as u32,
            CONSOLE_CONVERSION_PATTERN,
            log_config,
        )),
        _ => None,
    }
}
