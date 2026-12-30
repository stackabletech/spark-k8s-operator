//! Builders that turn a `ValidatedSparkConnectServer` into Kubernetes resources.
//!
//! These are grouped by role (`server`, `executor`) rather than by resource kind: each Spark
//! Connect role bundles a cohesive set of builders — its ConfigMap, StatefulSet/pod template,
//! Spark properties, environment variables and JVM arguments — so keeping a role's builders
//! together in one module is clearer than scattering them across per-kind modules.

pub(crate) mod executor;
pub(crate) mod rbac;
pub(crate) mod server;
pub(crate) mod service;

use std::marker::PhantomData;

use snafu::{ResultExt, Snafu};
use stackable_operator::{
    builder::meta::ObjectMetaBuilder,
    kube::ResourceExt,
    kvp::Labels,
    v2::{builder::meta::ownerreference_from_resource, kvp::label, types::operator::RoleName},
};

use crate::connect::{
    common::{self, SparkConnectRole},
    controller::{
        Prepared, SparkConnectResources,
        build::rbac::{build_role_binding, build_service_account},
        validate::{CONTROLLER_NAME, OPERATOR_NAME, PRODUCT_NAME, ValidatedSparkConnectServer},
    },
};

#[derive(Snafu, Debug)]
pub enum Error {
    #[snafu(display("failed to build connect server S3 properties"))]
    S3SparkProperties { source: crate::connect::s3::Error },

    #[snafu(display("failed to build connect server properties"))]
    ServerProperties { source: server::Error },

    #[snafu(display("failed to build connect executor properties"))]
    ExecutorProperties { source: executor::Error },

    #[snafu(display("failed to serialize connect properties"))]
    SerializeProperties { source: common::Error },

    #[snafu(display("failed to build spark connect executor config map for {name}"))]
    BuildExecutorConfigMap {
        source: executor::Error,
        name: String,
    },

    #[snafu(display("failed to build connect executor pod template"))]
    ExecutorPodTemplate { source: executor::Error },

    #[snafu(display("failed to serialize executor pod template"))]
    ExecutorPodTemplateSerde { source: yaml_serde::Error },

    #[snafu(display("failed to build spark connect server config map for {name}"))]
    BuildServerConfigMap { source: server::Error, name: String },

    #[snafu(display("failed to build spark connect stateful set"))]
    BuildServerStatefulSet { source: server::Error },
}

/// Builds every Kubernetes resource for the given validated SparkConnectServer.
pub(crate) fn build(
    validated: &ValidatedSparkConnectServer,
    user_args: &[String],
) -> Result<SparkConnectResources<Prepared>, Error> {
    let resolved_s3 = &validated.cluster_config.resolved_s3;

    // Headless service used by executors to connect back to the driver, plus the metrics service.
    let headless_service = service::build_headless_service(validated);
    let metrics_service = service::build_metrics_service(validated);

    let spark_props = common::spark_properties(&[
        resolved_s3
            .spark_properties()
            .context(S3SparkPropertiesSnafu)?,
        server::server_properties(validated, &headless_service).context(ServerPropertiesSnafu)?,
        executor::executor_properties(validated).context(ExecutorPropertiesSnafu)?,
    ])
    .context(SerializePropertiesSnafu)?;

    let executor_config_map =
        executor::executor_config_map(validated).context(BuildExecutorConfigMapSnafu {
            name: validated.name_any(),
        })?;

    let executor_pod_template = yaml_serde::to_string(
        &executor::executor_pod_template(validated, &executor_config_map)
            .context(ExecutorPodTemplateSnafu)?,
    )
    .context(ExecutorPodTemplateSerdeSnafu)?;

    let server_config_map =
        server::server_config_map(validated, &spark_props, &executor_pod_template).context(
            BuildServerConfigMapSnafu {
                name: validated.name_any(),
            },
        )?;

    let listener = server::build_listener(validated);

    let args = server::command_args(user_args, &validated.server_containerdebug);
    let stateful_set =
        server::build_stateful_set(validated, &server_config_map, &listener.name_any(), args)
            .context(BuildServerStatefulSetSnafu)?;

    Ok(SparkConnectResources {
        service_accounts: vec![build_service_account(validated)],
        role_bindings: vec![build_role_binding(validated)],
        services: vec![headless_service, metrics_service],
        config_maps: vec![executor_config_map, server_config_map],
        listeners: vec![listener],
        stateful_sets: vec![stateful_set],
        status: PhantomData,
    })
}

/// Object metadata for a child resource named `name`, owned by the SparkConnectServer and
/// carrying the recommended labels for the given role.
pub(crate) fn object_meta(
    validated: &ValidatedSparkConnectServer,
    name: impl Into<String>,
    role: SparkConnectRole,
) -> ObjectMetaBuilder {
    let mut builder = ObjectMetaBuilder::new();
    builder
        .name_and_namespace(validated)
        .name(name)
        .ownerreference(ownerreference_from_resource(validated, None, Some(true)))
        .with_labels(recommended_labels_for_role_resources(validated, &role));
    builder
}

/// Recommended labels for resources shared by the whole Spark Connect server, like the RBAC
/// resources.
pub(crate) fn recommended_labels_for_cluster_resources(
    server: &ValidatedSparkConnectServer,
) -> Labels {
    label::recommended_labels_for_cluster_resources(
        &server.name,
        &PRODUCT_NAME,
        &server.product_version,
        &OPERATOR_NAME,
        &CONTROLLER_NAME,
    )
}

/// Recommended labels for resources of the given role.
///
/// Spark Connect has no role groups, so all role resources use these labels (without a role
/// group label).
pub(crate) fn recommended_labels_for_role_resources(
    server: &ValidatedSparkConnectServer,
    role_name: &RoleName,
) -> Labels {
    label::recommended_labels_for_role_resources(
        &server.name,
        &PRODUCT_NAME,
        &server.product_version,
        &OPERATOR_NAME,
        &CONTROLLER_NAME,
        role_name,
    )
}

/// Recommended labels for role resources which cannot be mutated and should therefore not
/// include the product version, like the listener PVC in the StatefulSet's
/// `volumeClaimTemplates`.
///
/// Spark Connect has no role groups, so all role resources use these labels (without a role
/// group label).
pub(crate) fn recommended_labels_for_unversioned_role_resources(
    server: &ValidatedSparkConnectServer,
    role_name: &RoleName,
) -> Labels {
    Labels::from_iter([
        label::label_app_kubernetes_io_instance(&server.name),
        label::label_app_kubernetes_io_name(&PRODUCT_NAME),
        label::label_app_kubernetes_io_component(role_name),
        label::label_app_kubernetes_io_managed_by(&OPERATOR_NAME, &CONTROLLER_NAME),
        label::label_stackable_tech_vendor(),
    ])
}

/// Selector labels matching the pods of the given role.
pub(crate) fn role_selector(server: &ValidatedSparkConnectServer, role_name: &RoleName) -> Labels {
    label::role_selector(&server.name, &PRODUCT_NAME, role_name)
}

#[cfg(test)]
pub(crate) mod test_support {
    use indoc::indoc;
    use stackable_operator::{
        cli::OperatorEnvironmentOptions, commons::product_image_selection::PullPolicy,
        utils::yaml_from_str_singleton_map,
    };

    use crate::connect::{
        controller::{
            dereference::DereferencedSparkConnectServer,
            validate::{ValidatedSparkConnectServer, validate},
        },
        crd::v1alpha1,
        s3::ResolvedS3,
    };

    /// Minimal S3-free `SparkConnectServer` fixture, keeping the dereference step client-free;
    /// the `uid` allows owner references to be derived from it.
    ///
    /// The cluster name (`my-connect`) deliberately differs from the product name
    /// (`spark-connect`), so tests asserting recommended labels catch swapped `name`/`instance`
    /// values.
    pub const CONNECT_YAML: &str = indoc! {r#"
        apiVersion: spark.stackable.tech/v1alpha1
        kind: SparkConnectServer
        metadata:
          name: my-connect
          namespace: default
          uid: 12345678-1234-1234-1234-123456789012
        spec:
          image:
            productVersion: 4.1.2
        "#};

    /// [`CONNECT_YAML`] with an explicit `pullPolicy`, appended to the `spec.image` block that
    /// [`CONNECT_YAML`] ends with.
    fn connect_yaml_with_pull_policy(pull_policy: &PullPolicy) -> String {
        format!("{CONNECT_YAML}    pullPolicy: {}\n", pull_policy.as_ref())
    }

    /// Runs the real validate step against the minimal fixture.
    pub fn minimal_validated_cluster() -> ValidatedSparkConnectServer {
        let scs: v1alpha1::SparkConnectServer = yaml_from_str_singleton_map(CONNECT_YAML)
            .expect("invalid test SparkConnectServer YAML");
        validate(
            &scs,
            DereferencedSparkConnectServer {
                resolved_s3: ResolvedS3::none(),
            },
            &OperatorEnvironmentOptions {
                operator_namespace: "stackable-operators".to_string(),
                operator_service_name: "spark-k8s-operator".to_string(),
                image_repository: "oci.example.org/sdp".to_string(),
            },
        )
        .expect("validate should succeed for the test fixture")
    }

    pub fn validated_cluster_with_s3_tls(pull_policy: &PullPolicy) -> ValidatedSparkConnectServer {
        let scs: v1alpha1::SparkConnectServer =
            yaml_from_str_singleton_map(&connect_yaml_with_pull_policy(pull_policy))
                .expect("invalid test SparkConnectServer YAML");
        validate(
            &scs,
            DereferencedSparkConnectServer {
                resolved_s3: ResolvedS3::tls_connection(),
            },
            &OperatorEnvironmentOptions {
                operator_namespace: "stackable-operators".to_string(),
                operator_service_name: "spark-k8s-operator".to_string(),
                image_repository: "oci.example.org/sdp".to_string(),
            },
        )
        .expect("validate should succeed for the test fixture")
    }
}

#[cfg(test)]
mod tests {
    use rstest::*;
    use stackable_operator::{
        commons::product_image_selection::PullPolicy,
        crd::containerdebug::ValidatedContainerdebugConfig, shared::time::Duration,
    };

    use super::*;
    use crate::{
        connect::{common::object_name, crd::SparkConnectContainer},
        crd::constants::{SPARK_AUTHENTICATE, SPARK_DEFAULTS_FILE_NAME, VOLUME_MOUNT_PATH_LOG},
    };

    const PULL_POLICY_PROPERTY: &str = "spark.kubernetes.container.image.pullPolicy";

    /// The lines that set `property` in the rendered `spark-defaults.conf`, with the given
    /// `configOverrides` for it.
    fn rendered_property_lines(
        mut validated: ValidatedSparkConnectServer,
        property: &str,
        server_override: Option<&str>,
        executor_override: Option<&str>,
    ) -> Vec<String> {
        for (overrides, value) in [
            (&mut validated.server_overrides, server_override),
            (&mut validated.executor_overrides, executor_override),
        ] {
            if let Some(value) = value {
                overrides
                    .config_overrides
                    .spark_defaults_conf
                    .overrides
                    .insert(property.to_string(), value.to_string());
            }
        }

        let resources = build(&validated, &[]).expect("the resources can be built");
        let server_cm_name = object_name(&validated.name_any(), SparkConnectRole::Server);
        let prefix = format!("{property}=");
        resources
            .config_maps
            .iter()
            .find(|cm| cm.name_any() == server_cm_name)
            .and_then(|cm| cm.data.as_ref())
            .and_then(|data| data.get(SPARK_DEFAULTS_FILE_NAME))
            .expect("the server ConfigMap contains spark-defaults.conf")
            .lines()
            .filter(|line| line.starts_with(&prefix))
            .map(str::to_string)
            .collect()
    }

    #[rstest]
    #[case::from_the_resolved_image(None, None, "Never")]
    #[case::server_config_override_wins(Some("Always"), None, "Always")]
    #[case::executor_config_override_wins(None, Some("Always"), "Always")]
    fn config_overrides_override_the_operator_set_pull_policy(
        #[case] server_override: Option<&str>,
        #[case] executor_override: Option<&str>,
        #[case] expected: &str,
    ) {
        assert_eq!(
            rendered_property_lines(
                test_support::validated_cluster_with_s3_tls(&PullPolicy::Never),
                PULL_POLICY_PROPERTY,
                server_override,
                executor_override,
            ),
            [format!("{PULL_POLICY_PROPERTY}={expected}")]
        );
    }

    #[rstest]
    #[case::on_by_default(None, None, "true")]
    #[case::server_override_wins(Some("false"), None, "false")]
    #[case::executor_override_wins(None, Some("false"), "false")]
    #[case::executor_wins_over_server(Some("true"), Some("false"), "false")]
    fn config_overrides_override_the_authentication_default(
        #[case] server_override: Option<&str>,
        #[case] executor_override: Option<&str>,
        #[case] expected: &str,
    ) {
        assert_eq!(
            rendered_property_lines(
                test_support::minimal_validated_cluster(),
                SPARK_AUTHENTICATE,
                server_override,
                executor_override,
            ),
            [format!("{SPARK_AUTHENTICATE}={expected}")]
        );
    }

    /// The server container starts `containerdebug` from the validated server config. The
    /// command itself is owned (and tested) by operator-rs, so only the wiring is checked here.
    #[rstest]
    #[case::enabled(ValidatedContainerdebugConfig::Enabled {
        interval: Duration::from_minutes_unchecked(10)
    })]
    #[case::disabled(ValidatedContainerdebugConfig::Disabled)]
    fn server_container_starts_containerdebug_from_config(
        #[case] containerdebug: ValidatedContainerdebugConfig,
    ) {
        let expected = containerdebug.background_command(VOLUME_MOUNT_PATH_LOG);
        let mut validated = test_support::minimal_validated_cluster();
        validated.server_containerdebug = containerdebug;

        let resources = build(&validated, &[]).expect("the resources can be built");
        let args = resources
            .stateful_sets
            .into_iter()
            .next()
            .and_then(|stateful_set| stateful_set.spec)
            .and_then(|spec| spec.template.spec)
            .expect("the StatefulSet has a pod spec")
            .containers
            .into_iter()
            .find(|container| container.name == SparkConnectContainer::Spark.name().to_string())
            .expect("the spark container exists")
            .args
            .expect("the spark container has args")
            .join("\n");

        assert_eq!(
            args.lines()
                .map(str::trim)
                .find(|line| line.starts_with("containerdebug ")),
            expected.as_deref(),
            "args: {args}"
        );
    }
}
