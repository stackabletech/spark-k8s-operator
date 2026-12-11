use std::{collections::BTreeMap, str::FromStr};

use snafu::{ResultExt, Snafu};
use stackable_operator::{
    builder::{
        self,
        configmap::ConfigMapBuilder,
        meta::ObjectMetaBuilder,
        pod::{PodBuilder, security::PodSecurityContextBuilder, volume::VolumeBuilder},
    },
    commons::resources::{CpuLimits, MemoryLimits, Resources},
    k8s_openapi::{
        DeepMerge,
        api::core::v1::{ConfigMap, PodTemplateSpec},
    },
    kube::ResourceExt,
    product_logging::framework::{VECTOR_CONFIG_FILE, calculate_log_volume_size_limit},
    v2::{
        builder::pod::container::{EnvVarSet, new_container_builder},
        product_logging::framework::vector_container,
        role_group_utils::ResourceNames,
        role_utils::JavaCommonConfig,
        types::operator::{RoleGroupName, RoleName},
    },
};

use crate::{
    connect::{
        common::{self, SparkConnectRole, object_name},
        controller::{
            build::{object_meta, recommended_labels_for_role_resources},
            validate::ValidatedSparkConnectServer,
        },
        crd::{
            CONNECT_EXECUTOR_ROLE_NAME, DEFAULT_SPARK_CONNECT_GROUP_NAME, SparkConnectContainer,
            v1alpha1,
        },
        s3,
    },
    crd::constants::{
        JVM_SECURITY_PROPERTIES_FILE, LOG4J2_CONFIG_FILE, MAX_SPARK_LOG_FILES_SIZE,
        METRICS_PROPERTIES_FILE, POD_TEMPLATE_FILE, VOLUME_MOUNT_NAME_CONFIG,
        VOLUME_MOUNT_NAME_LOG, VOLUME_MOUNT_NAME_LOG_CONFIG, VOLUME_MOUNT_PATH_CONFIG,
        VOLUME_MOUNT_PATH_LOG, VOLUME_MOUNT_PATH_LOG_CONFIG,
    },
    product_logging,
};

#[derive(Snafu, Debug)]
#[allow(clippy::enum_variant_names)]
pub enum Error {
    #[snafu(display("failed to add volume"))]
    AddVolume { source: builder::pod::Error },

    #[snafu(display("failed to add volume mount"))]
    AddVolumeMount {
        source: builder::pod::container::Error,
    },

    #[snafu(display("failed build connect executor security properties"))]
    ExecutorJvmSecurityProperties { source: common::Error },

    #[snafu(display("executor metrics properties for spark connect {name}",))]
    MetricsProperties { source: common::Error, name: String },

    #[snafu(display("failed to build connect executor config map [{cm_name}]"))]
    InvalidConfigMap {
        source: builder::configmap::Error,
        cm_name: String,
    },

    #[snafu(display("failed to build S3 volumes and mounts for executors"))]
    BuildS3VolumesAndMounts { source: s3::Error },

    #[snafu(display("failed to create the init container for the S3 truststore"))]
    TrustStoreInitContainer { source: s3::Error },
}

// The executor pod template can contain only a handful of properties.
// because spark overrides them.
//
// See https://spark.apache.org/docs/latest/running-on-kubernetes.html#pod-template-properties
// for a list of properties that are overridden/changed by Spark.
//
// Most notable properties that cannot be set here are:
// - container resources
//
#[allow(clippy::result_large_err)]
pub fn executor_pod_template(
    validated: &ValidatedSparkConnectServer,
    config_map: &ConfigMap,
) -> Result<PodTemplateSpec, Error> {
    let config = &validated.executor_config;
    let resolved_product_image = &validated.resolved_product_image;
    let resolved_s3 = &validated.cluster_config.resolved_s3;
    // The operator sets no environment variables on the executor container, so the user's
    // `envOverrides` are all there is. `FILE_LOG_DIRECTORY` in particular would have no effect,
    // because `containerdebug` is not started in the executor containers.
    let container_env = validated.executor_overrides.env_overrides.clone();

    let (s3_volumes, s3_volume_mounts) = resolved_s3
        .volumes_and_mounts()
        .context(BuildS3VolumesAndMountsSnafu)?;

    let mut container = new_container_builder(SparkConnectContainer::Spark.name());
    container
        .add_volume_mount(VOLUME_MOUNT_NAME_CONFIG.as_ref(), VOLUME_MOUNT_PATH_CONFIG)
        .expect("The mount paths are statically defined and there should be no duplicates.")
        .add_volume_mount(VOLUME_MOUNT_NAME_LOG.as_ref(), VOLUME_MOUNT_PATH_LOG)
        .expect("The mount paths are statically defined and there should be no duplicates.");

    // `add_env_vars` creates the `env` list even for an empty set, which would show up as
    // `env: []` in the rendered pod template.
    if container_env.iter().next().is_some() {
        container.add_env_vars(container_env);
    }

    let metadata = ObjectMetaBuilder::new()
        .with_labels(recommended_labels_for_role_resources(
            validated,
            &SparkConnectRole::Executor,
        ))
        .build();

    let mut template = PodBuilder::new();
    template
        .metadata(metadata)
        .image_pull_secrets_from_product_image(resolved_product_image)
        .affinity(&config.affinity)
        .add_volume(
            VolumeBuilder::new(VOLUME_MOUNT_NAME_LOG.as_ref())
                .with_empty_dir(
                    None::<String>,
                    Some(calculate_log_volume_size_limit(&[MAX_SPARK_LOG_FILES_SIZE])),
                )
                .build(),
        )
        .context(AddVolumeSnafu)?
        .add_volume(
            VolumeBuilder::new(VOLUME_MOUNT_NAME_CONFIG.as_ref())
                .with_config_map(config_map.name_unchecked())
                .build(),
        )
        .context(AddVolumeSnafu)?
        // This is needed for shared enpryDir volumes with other containers like the truststore
        // init container.
        .security_context(
            PodSecurityContextBuilder::with_stackable_defaults()
                .fs_group(1000)
                .build(),
        );

    // Add custom log4j config map volumes if configured. The mount path is a constant, so the
    // mount cannot collide with the other operator-managed mounts and adding it is infallible.
    // It is added before the S3 mounts below, which are derived from user input. Adding the
    // volume stays fallible, because the volume is built from computed arguments.
    if let Some(cm_name) = config.log_config_map() {
        container
            .add_volume_mount(
                VOLUME_MOUNT_NAME_LOG_CONFIG.as_ref(),
                VOLUME_MOUNT_PATH_LOG_CONFIG,
            )
            .expect("The mount paths are statically defined and there should be no duplicates.");

        template
            .add_volume(
                VolumeBuilder::new(VOLUME_MOUNT_NAME_LOG_CONFIG.as_ref())
                    .with_config_map(cm_name)
                    .build(),
            )
            .context(AddVolumeSnafu)?;
    }

    // S3: Add volumes and mounts (credentials and certificates) needed for accessing S3 buckets.
    // Their names embed the user-supplied SecretClass names, so they can collide with the
    // operator-managed ones and these adds stay fallible.
    container
        .add_volume_mounts(s3_volume_mounts)
        .context(AddVolumeMountSnafu)?;
    template.add_volumes(s3_volumes).context(AddVolumeSnafu)?;

    // S3: Add truststore init container for S3 endpoint communication with TLS.
    if let Some(truststore_init_container) = resolved_s3
        .truststore_init_container(resolved_product_image)
        .context(TrustStoreInitContainerSnafu)?
    {
        template.add_init_container(truststore_init_container);
    }

    template.add_container(container.build());

    // Vector log-aggregation sidecar (symmetric with the server), added when the executor enables
    // the Vector agent.
    if let Some(vector_log_config) = &validated.executor_logging.vector_container {
        // The Vector sidecar's `CLUSTER_NAME`/`ROLE_NAME`/`ROLE_GROUP_NAME` log-metadata env vars.
        // These do NOT affect resource naming: Spark Connect keeps its `{cluster}-{role}` names.
        let vector_resource_names = ResourceNames {
            cluster_name: validated.name.clone(),
            role_name: RoleName::from_str(CONNECT_EXECUTOR_ROLE_NAME)
                .expect("CONNECT_EXECUTOR_ROLE_NAME is a valid role name"),
            role_group_name: RoleGroupName::from_str(DEFAULT_SPARK_CONNECT_GROUP_NAME)
                .expect("DEFAULT_SPARK_CONNECT_GROUP_NAME is a valid role group name"),
        };

        template.add_init_container(product_logging::into_native_sidecar(vector_container(
            SparkConnectContainer::Vector.name(),
            resolved_product_image,
            vector_log_config,
            &vector_resource_names,
            &VOLUME_MOUNT_NAME_CONFIG,
            &VOLUME_MOUNT_NAME_LOG,
            EnvVarSet::new(),
        )));
    }

    let mut result = template.build_template();

    // Merge user provided pod spec if any
    result.merge_from(validated.executor_overrides.pod_overrides.clone());

    Ok(result)
}

pub(crate) fn executor_properties(
    validated: &ValidatedSparkConnectServer,
) -> Result<BTreeMap<String, Option<String>>, Error> {
    let config = &validated.executor_config;
    let resolved_product_image = &validated.resolved_product_image;
    let spark_image = resolved_product_image.image.clone();

    let mut result: BTreeMap<String, Option<String>> = [
        (
            "spark.kubernetes.executor.container.image".to_string(),
            Some(spark_image),
        ),
        // Must be the same value as `spark.driver.extraClassPath`, see `common::extra_class_path`.
        (
            "spark.executor.extraClassPath".to_string(),
            Some(common::extra_class_path(
                &resolved_product_image.product_version,
            )),
        ),
        (
            "spark.executor.defaultJavaOptions".to_string(),
            Some(executor_jvm_args(
                validated.executor_overrides.jvm_config.as_ref(),
                config,
            )),
        ),
        (
            "spark.kubernetes.executor.podTemplateFile".to_string(),
            Some(format!("{VOLUME_MOUNT_PATH_CONFIG}/{POD_TEMPLATE_FILE}")),
        ),
        (
            "spark.kubernetes.executor.podTemplateContainerName".to_string(),
            Some(SparkConnectContainer::Spark.name().to_string()),
        ),
    ]
    .into();

    // ========================================
    // Add executor resource properties
    let Resources {
        cpu: CpuLimits { min, max },
        memory: MemoryLimits {
            limit,
            runtime_limits: _,
        },
        storage: _,
    } = &config.resources;
    result.insert(
        "spark.kubernetes.executor.limit.cores".to_string(),
        max.clone().map(|v| v.0),
    );
    result.insert(
        "spark.kubernetes.executor.request.cores".to_string(),
        min.clone().map(|v| v.0),
    );
    result.insert(
        "spark.executor.memory".to_string(),
        limit.clone().map(|v| v.0),
    );
    // This ensures that the pod's memory limit is exactly the value
    // in `config.resources.memory.limit`.
    // By default, Spark computes an `executor.memoryOverhead` as 6-10% from the
    // `executor.memory`.
    result.insert(
        "spark.executor.memoryOverhead".to_string(),
        Some("0".to_string()),
    );

    // ========================================
    // Add the user provided executor properties

    let config_overrides = validated
        .executor_overrides
        .config_overrides
        .spark_defaults_conf
        .overrides
        .clone();

    result.extend(config_overrides.into_iter().map(|(k, v)| (k, Some(v))));

    Ok(result)
}

fn executor_jvm_args(
    jvm_config: Option<&JavaCommonConfig>,
    config: &v1alpha1::ExecutorConfig,
) -> String {
    let mut jvm_args = vec![format!(
        "-Djava.security.properties={VOLUME_MOUNT_PATH_CONFIG}/{JVM_SECURITY_PROPERTIES_FILE}"
    )];

    if config.log_config_map().is_some() {
        jvm_args.push(format!(
            "-Dlog4j.configurationFile={VOLUME_MOUNT_PATH_LOG_CONFIG}/{LOG4J2_CONFIG_FILE}"
        ));
    }

    common::jvm_args(&jvm_args, jvm_config)
}

// Assemble the configuration of the spark-connect executor.
// This config map contains the following entries:
// - security.properties   : with jvm dns cache ttls
// - log4j2.properties     : with logging configuration (if configured)
//
pub(crate) fn executor_config_map(
    validated: &ValidatedSparkConnectServer,
) -> Result<ConfigMap, Error> {
    let config = &validated.executor_config;
    let config_overrides = Some(&validated.executor_overrides.config_overrides);
    let cm_name = object_name(&validated.name_any(), SparkConnectRole::Executor);

    let security_properties_overrides = config_overrides
        .map(|config_overrides| config_overrides.security_properties.overrides.clone())
        .unwrap_or_default();

    let jvm_sec_props = common::security_properties(security_properties_overrides)
        .context(ExecutorJvmSecurityPropertiesSnafu)?;

    let metrics_properties_overrides = config_overrides
        .map(|config_overrides| config_overrides.metrics_properties.overrides.clone())
        .unwrap_or_default();

    let metrics_props = common::metrics_properties(metrics_properties_overrides).context(
        MetricsPropertiesSnafu {
            name: validated.name_any(),
        },
    )?;

    let mut cm_builder = ConfigMapBuilder::new();

    cm_builder
        .metadata(object_meta(validated, &cm_name, SparkConnectRole::Executor).build())
        .add_data(JVM_SECURITY_PROPERTIES_FILE, jvm_sec_props)
        .add_data(METRICS_PROPERTIES_FILE, metrics_props);

    if let Some(log4j2) =
        product_logging::build_log4j2(&config.logging, SparkConnectContainer::Spark)
    {
        cm_builder.add_data(LOG4J2_CONFIG_FILE, log4j2);
    }
    if config.logging.enable_vector_agent {
        cm_builder.add_data(
            VECTOR_CONFIG_FILE,
            product_logging::vector_config_file_content(),
        );
    }

    cm_builder
        .build()
        .context(InvalidConfigMapSnafu { cm_name })
}

#[cfg(test)]
mod tests {
    use stackable_operator::{
        commons::product_image_selection::PullPolicy,
        k8s_openapi::{api::core::v1::EnvVar, apimachinery::pkg::apis::meta::v1::ObjectMeta},
        v2::builder::pod::container::EnvVarName,
    };

    use super::*;
    use crate::{
        connect::controller::build::test_support::{
            minimal_validated_cluster, validated_cluster_with_s3_tls,
        },
        crd::constants::FILE_LOG_DIRECTORY,
    };

    #[test]
    fn image_pull_policy_is_set_on_every_container_spark_does_not_rebuild() {
        let pull_policy = PullPolicy::Never;
        let validated = validated_cluster_with_s3_tls(&pull_policy);
        let config_map = ConfigMap {
            metadata: ObjectMeta {
                name: Some("my-connect-executor".to_string()),
                ..ObjectMeta::default()
            },
            ..ConfigMap::default()
        };

        let pod_spec = executor_pod_template(&validated, &config_map)
            .expect("the executor pod template can be built")
            .spec
            .expect("the executor pod template has a spec");

        let policies: Vec<(&str, Option<&str>)> = pod_spec
            .init_containers
            .iter()
            .flatten()
            .chain(pod_spec.containers.iter())
            .map(|container| {
                (
                    container.name.as_str(),
                    container.image_pull_policy.as_deref(),
                )
            })
            .collect();

        assert_eq!(
            vec![
                ("tls-truststore-init", Some(pull_policy.as_ref())),
                ("spark", None),
            ],
            policies
        );
    }

    /// The user's `envOverrides` must reach the executor container exactly once. The operator
    /// sets no environment variables there, so there is no operator-set value to replace.
    #[test]
    fn env_overrides_are_applied_to_the_executor_container() {
        let mut validated = minimal_validated_cluster();
        validated.executor_overrides.env_overrides = EnvVarSet::new().with_value(
            &EnvVarName::from_str_unsafe("FILE_LOG_DIRECTORY"),
            "/custom/log/dir",
        );

        let config_map = ConfigMap {
            metadata: ObjectMeta {
                name: Some("my-connect-executor".to_string()),
                ..ObjectMeta::default()
            },
            ..ConfigMap::default()
        };

        let pod_template = executor_pod_template(&validated, &config_map)
            .expect("the executor pod template can be built");

        let env: Vec<EnvVar> = pod_template
            .spec
            .expect("the pod template has a spec")
            .containers
            .iter()
            .find(|container| container.name == "spark")
            .expect("the spark container exists")
            .env
            .clone()
            .expect("the spark container has env vars");

        let matching: Vec<&EnvVar> = env
            .iter()
            .filter(|env_var| env_var.name == FILE_LOG_DIRECTORY.as_ref())
            .collect();

        // Exactly once, so a future operator-set value cannot end up duplicated next to it.
        assert_eq!(matching.len(), 1);
        assert_eq!(matching[0].value.as_deref(), Some("/custom/log/dir"));
    }
}
