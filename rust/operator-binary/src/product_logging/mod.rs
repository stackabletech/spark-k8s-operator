use std::fmt::Display;

use stackable_operator::{
    k8s_openapi::api::core::v1::{Container, EnvVar},
    memory::BinaryMultiple,
    product_logging::{
        self,
        spec::{ContainerLogConfig, ContainerLogConfigChoice, Logging},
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

// Caps Vector's graceful shutdown (default 60 s) so that an unreachable aggregator delays the end
// of the Pod by at most this long.
const VECTOR_GRACEFUL_SHUTDOWN_LIMIT_SECS: &str = "10";

// Replaces the script of `vector_container` for the native sidecar, see
// https://github.com/stackabletech/operator-rs/blob/b0b8ca31a79da03b3fa20507b709390d2647efe4/crates/stackable-operator/src/v2/product_logging/framework.rs#L196-L205
// It stops Vector when the shutdown file appears or when the kubelet sends SIGTERM after the main
// container has exited.
const VECTOR_SIDECAR_SCRIPT: &str = "\
mkdir --parents /stackable/log/_vector-state
/stackable/bin/vector-with-env-var-interpolation & vector_pid=$!
# Without a trap, bash as PID 1 ignores SIGTERM.
stop_requested=false
trap 'stop_requested=true' TERM
mkdir -p /stackable/log/_vector
set +x
while [ ! -f /stackable/log/_vector/shutdown ] && [ \"$stop_requested\" = false ]; do
    # Exiting makes the kubelet restart the container, and Vector resumes from its saved state.
    if ! kill -0 \"$vector_pid\" 2>/dev/null; then
        echo \"Vector exited unexpectedly\"
        exit 1
    fi
    # Bash runs the trap only between commands, but at once during `wait`.
    inotifywait -qq --event create --timeout 1 /stackable/log/_vector & wait $! || true
done
set -x
echo \"Stopping Vector (SIGTERM received: $stop_requested)\"
# Vector reads a file that has been quiet only every 2 s, and stops without another read on SIGTERM.
sleep 3
kill $vector_pid
# Vector is killed with the container once this script exits, so wait for it to finish sending, also
# if SIGTERM interrupts `wait`.
while kill -0 \"$vector_pid\" 2>/dev/null; do wait \"$vector_pid\" || true; done";

/// Turns the container built by `vector_container` into a native sidecar: an init container with
/// `restartPolicy: Always`, which the kubelet stops once the main container has exited, also if that
/// container died before writing the shutdown file, e.g. when it was OOM killed.
pub fn into_native_sidecar(mut vector: Container) -> Container {
    vector.restart_policy = Some("Always".to_owned());
    vector.args = Some(vec![VECTOR_SIDECAR_SCRIPT.to_owned()]);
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
