use std::{fmt::Display, str::FromStr};

use indoc::formatdoc;
use stackable_operator::{
    commons::product_image_selection::ResolvedProductImage,
    constant,
    k8s_openapi::api::core::v1::Container,
    memory::BinaryMultiple,
    product_logging::{
        self,
        spec::{ContainerLogConfig, ContainerLogConfigChoice, Logging},
    },
    utils::COMMON_BASH_TRAP_FUNCTIONS,
    v2::{
        builder::pod::container::{EnvVarName, EnvVarSet},
        product_logging::framework::{VectorContainerLogConfig, vector_container},
        role_group_utils::ResourceNames,
        types::kubernetes::{ContainerName, VolumeName},
    },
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

/// Builds the Vector log-collection container as a native sidecar, i.e. an init container with
/// `restartPolicy: Always`, which must be added with [`PodBuilder::add_init_container`].
///
/// Unlike [`vector_container`], Vector ignores the shutdown file. The kubelet sends SIGTERM to
/// native sidecars after all regular containers have exited. The SIGTERM is forwarded to Vector,
/// which then sends the remaining logs. If Vector crashes, the container exits and the kubelet
/// restarts it.
///
/// After SIGTERM, Vector gets 10 s to send the remaining logs before it forces the shutdown
/// (`VECTOR_GRACEFUL_SHUTDOWN_LIMIT_SECS`, Vector's default is 60 s). With a reachable aggregator,
/// Vector exited about 1 s after SIGTERM in tests. With an unreachable one, the limit bounds how long
/// Vector keeps a finished driver or executor Pod running. When the Pod is deleted, Vector only gets
/// SIGTERM after the Spark container has terminated, and both share the Pod's termination grace
/// period (Kubernetes default 30 s, not set by the operator). The kubelet force-terminates containers
/// that still run when it is over, so a limit beyond would not take effect. This is a judgment call and does not
/// reflect a well tested limit.
///
/// FIXME: All of this belongs into [`vector_container`], but we were forced to take a shortcut...
/// See <https://github.com/stackabletech/issues/issues/860> for details.
/// Replace with `stackable_operator::v2::product_logging::framework::vector_container` and
/// `VectorContainerMode::NativeSidecar` once released (stackabletech/operator-rs#1317).
///
/// [`PodBuilder::add_init_container`]: stackable_operator::builder::pod::PodBuilder::add_init_container
pub fn build_native_logging_container(
    container_name: &ContainerName,
    image: &ResolvedProductImage,
    vector_log_config: &VectorContainerLogConfig,
    resource_names: &ResourceNames,
    log_config_volume_name: &VolumeName,
    log_volume_name: &VolumeName,
    extra_env_vars: EnvVarSet,
) -> Container {
    // Bounds how long an unreachable aggregator can delay the end of the Pod (Vector default: 60s).
    constant!(ENV_VAR_VECTOR_GRACEFUL_SHUTDOWN_LIMIT_SECS: EnvVarName = "VECTOR_GRACEFUL_SHUTDOWN_LIMIT_SECS");

    let mut vector_container = vector_container(
        container_name,
        image,
        vector_log_config,
        resource_names,
        log_config_volume_name,
        log_volume_name,
        extra_env_vars.with_value(&ENV_VAR_VECTOR_GRACEFUL_SHUTDOWN_LIMIT_SECS, "10"),
    );

    vector_container.restart_policy = Some("Always".to_owned());

    // `DATA_DIR` is set by `vector_container`.
    vector_container.args = Some(vec![formatdoc! {"
        {COMMON_BASH_TRAP_FUNCTIONS}
        mkdir --parents \"$DATA_DIR\"
        prepare_signal_handlers
        /stackable/bin/vector-with-env-var-interpolation &
        wait_for_termination $!"
    }]);

    vector_container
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
