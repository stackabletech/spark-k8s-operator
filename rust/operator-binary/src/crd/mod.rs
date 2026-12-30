//! This module provides all required CRD definitions and additional helper methods.

use std::{
    cmp::max,
    collections::{BTreeMap, HashMap},
    str::FromStr,
};

use const_format::concatcp;
use constants::*;
use history::LogFileDirectorySpec;
use logdir::ResolvedLogDir;
use serde::{Deserialize, Serialize};
use snafu::{OptionExt, ResultExt, Snafu, ensure};
use stackable_operator::{
    builder::pod::volume::{
        SecretFormat, SecretOperatorVolumeSourceBuilder, SecretOperatorVolumeSourceBuilderError,
        VolumeBuilder,
    },
    commons::{
        product_image_selection::{ProductImage, ResolvedProductImage},
        resources::{CpuLimits, MemoryLimits, Resources},
        secret_class::SecretClassVolumeProvisionParts,
    },
    config::{
        fragment::{self, ValidationError},
        merge::Merge,
    },
    constant,
    crd::{containerdebug::ValidatedContainerdebugConfig, openlineage, s3},
    k8s_openapi::{
        api::core::v1::{EmptyDirVolumeSource, EnvVar, PodTemplateSpec, Volume, VolumeMount},
        apimachinery::pkg::{api::resource::Quantity, apis::meta::v1::Time},
    },
    kube::{CustomResource, ResourceExt},
    memory::{BinaryMultiple, MemoryQuantity},
    product_logging,
    schemars::{self, JsonSchema},
    shared::time::Duration,
    utils::crds::raw_object_list_schema,
    v2::{
        builder::pod::container::{EnvVarName, EnvVarSet},
        config_overrides::KeyValueConfigOverrides,
        role_utils::{CommonConfiguration, JavaCommonConfig, RoleGroup},
        types::kubernetes::ConfigMapName,
    },
    versioned::versioned,
};

use crate::{
    config::jvm::construct_extra_java_options,
    crd::{
        cleanup::{Cleanup, ResolvedCleanup},
        job_dependencies::JobDependencies,
        roles::{
            RoleConfig, RoleConfigFragment, SparkApplicationRole, SparkContainer, SparkMode,
            SubmitConfig, SubmitConfigFragment, VolumeMounts,
        },
    },
    lineage::{append_conf_csv, openlineage_transport_env_vars, transport_base_url},
};

pub mod affinity;
pub mod cleanup;
pub mod constants;
pub mod history;
pub mod job_dependencies;
pub mod listener_ext;
pub mod logdir;
pub mod roles;
pub mod template_merger;
pub mod template_spec;
pub mod tlscerts;

#[derive(Snafu, Debug)]
pub enum Error {
    #[snafu(display("object has no namespace associated"))]
    NoNamespace,

    #[snafu(display("object has no name"), visibility(pub(crate)))]
    ObjectHasNoName,

    #[snafu(display("failed to convert java heap config to unit [{unit}]"))]
    FailedToConvertJavaHeap {
        source: stackable_operator::memory::Error,
        unit: String,
    },

    #[snafu(display("failed to parse value"))]
    FailedParseToFloatConversion,

    #[snafu(display("fragment validation failure"))]
    FragmentValidationFailure { source: ValidationError },

    #[snafu(display("failed to build TLS certificate SecretClass Volume"))]
    TlsCertSecretClassVolumeBuild {
        source: SecretOperatorVolumeSourceBuilderError,
    },

    #[snafu(display("failed to build S3 credentials Volume"))]
    S3CredentialsVolumeBuild {
        source: stackable_operator::commons::secret_class::SecretClassVolumeError,
    },

    #[snafu(display("failed to configure S3 bucket"))]
    ConfigureS3Bucket { source: s3::v1alpha1::BucketError },

    #[snafu(display("failed to configure S3 connection"))]
    ConfigureS3Connection {
        source: s3::v1alpha1::ConnectionError,
    },

    #[snafu(display("invalid environment variable name in the `env` list"))]
    ParseSparkEnvVarName {
        source: stackable_operator::v2::builder::pod::container::Error,
    },

    #[snafu(display(
        "invalid key [{key}] in the {SPARK_ENV_SH_FILE_NAME} configOverrides: the file is sourced \
        by the shell, so keys must be valid shell identifiers matching [a-zA-Z_][a-zA-Z0-9_]*"
    ))]
    InvalidSparkEnvShKey { key: String },

    #[snafu(display("failed to configure log directory"))]
    ConfigureLogDir { source: logdir::Error },
}

// `_STACKABLE_PRE_HOOK` is evaluated by the entrypoint script (run-spark.sh) in the Spark images
// before the actual JVM process is started; the operator uses it to run `containerdebug` in the
// background of the `spark` container of the driver and executor Pods.
constant!(pub STACKABLE_PRE_HOOK: EnvVarName = "_STACKABLE_PRE_HOOK");
constant!(PYTHONPATH: EnvVarName = "PYTHONPATH");
// The environment variable holding the trust store password; its value is the
// `STACKABLE_TLS_STORE_PASSWORD` string constant.
constant!(STACKABLE_TLS_STORE_PASSWORD_ENV: EnvVarName = "STACKABLE_TLS_STORE_PASSWORD");

pub type SparkApplicationJobRoleType =
    CommonConfiguration<SubmitConfigFragment, JavaCommonConfig, v1alpha1::ConfigOverrides>;

pub type SparkApplicationDriverRoleType =
    CommonConfiguration<RoleConfigFragment, JavaCommonConfig, v1alpha1::ConfigOverrides>;

pub type SparkApplicationExecutorRoleType =
    RoleGroup<RoleConfigFragment, JavaCommonConfig, v1alpha1::ConfigOverrides>;

/// A driver Pod, identified by name and ordered by creation.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DriverPod {
    /// Name of the driver pod for this application.
    /// This can change if the application job is restarted (usually due to an error).
    pub name: String,
    /// Creation timestamp for the application's driver pod.
    pub creation_timestamp: Time,
}

impl DriverPod {
    /// Whether this driver was created before `other`. Drivers created in the same second are
    /// ordered by name.
    pub fn is_older_than(&self, other: &DriverPod) -> bool {
        (self.creation_timestamp.0, &self.name) < (other.creation_timestamp.0, &other.name)
    }
}

#[versioned(
    version(name = "v1alpha1"),
    crates(
        kube_core = "stackable_operator::kube::core",
        kube_client = "stackable_operator::kube::client",
        k8s_openapi = "stackable_operator::k8s_openapi",
        schemars = "stackable_operator::schemars",
        versioned = "stackable_operator::versioned"
    )
)]
pub mod versioned {

    #[derive(Clone, Debug, Deserialize, PartialEq, Serialize, JsonSchema)]
    #[serde(rename_all = "camelCase")]
    pub(crate) struct ResolvedSparkApplicationTemplate {
        pub name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub uid: Option<String>,
    }
    #[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize, JsonSchema)]
    #[allow(clippy::derive_partial_eq_without_eq)]
    #[serde(rename_all = "camelCase")]
    pub struct SparkApplicationStatus {
        pub phase: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pub resolved_template_ref: Vec<ResolvedSparkApplicationTemplate>,

        /// The `cleanup` TTLs that apply to this application, after merging templates and
        /// filling in defaults. Set when the application is submitted.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub effective_cleanup: Option<ResolvedCleanup>,

        /// The current driver pod of the application.
        /// The application status is derived from this pod's `phase`.
        /// Older driver pods may exist if the application is restarted, but these
        /// pods do not influence the application's status anymore.
        /// They are only kept around according to `effectiveCleanup`
        /// and eventually deleted.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub driver_pod: Option<DriverPod>,
    }

    /// A Spark application run on Kubernetes by the Stackable operator for Apache Spark.
    /// Find more information on how to use it and the resources that the operator generates in the
    /// [operator documentation](DOCS_BASE_URL_PLACEHOLDER/spark-k8s/).
    ///
    /// The SparkApplication CRD looks a little different than the CRDs of the other products on the
    /// Stackable Data Platform.
    #[versioned(crd(
        doc = "A Spark application run on Kubernetes by the Stackable operator for Apache Spark.",
        group = "spark.stackable.tech",
        shortname = "sparkapp",
        status = "SparkApplicationStatus",
        namespaced,
    ))]
    #[derive(Clone, CustomResource, Debug, Deserialize, JsonSchema, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct SparkApplicationSpec {
        /// Mode: cluster or client. Currently only cluster is supported.
        pub mode: SparkMode,

        /// The main class - i.e. entry point - for JVM artifacts.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub main_class: Option<String>,

        /// The actual application file that will be called by `spark-submit`.
        pub main_application_file: String,

        /// User-supplied image containing spark-job dependencies that will be copied to the specified volume mount.
        /// See the [examples](DOCS_BASE_URL_PLACEHOLDER/spark-k8s/usage-guide/examples).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub image: Option<String>,

        // no doc - docs in ProductImage struct.
        pub spark_image: ProductImage,

        /// Name of the Vector aggregator [discovery ConfigMap](DOCS_BASE_URL_PLACEHOLDER/concepts/service_discovery).
        /// It must contain the key `ADDRESS` with the address of the Vector aggregator.
        /// Follow the [logging tutorial](DOCS_BASE_URL_PLACEHOLDER/tutorials/logging-vector-aggregator)
        /// to learn how to configure log aggregation with Vector.
        #[serde(skip_serializing_if = "Option::is_none")]
        pub vector_aggregator_config_map_name: Option<ConfigMapName>,

        /// How long the driver Pod is kept after it finished, separately for a succeeded and a
        /// failed driver.
        ///
        /// If `spark.kubernetes.driver.pod.name` is set in `sparkConf`, the driver pod is always
        /// deleted as soon as it finished. `cleanup` must then be unset or set both
        /// `afterSucceeded` and `afterFailed` to `0s`, otherwise the application is rejected.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub cleanup: Option<Cleanup>,

        /// The job builds a spark-submit command, complete with arguments and referenced dependencies
        /// such as templates, and passes it on to Spark.
        /// The reason this property uses its own type (SubmitConfigFragment) is because logging is not
        /// supported for spark-submit processes.
        //
        // IMPORTANT: Please note that the jvmArgumentOverrides have no effect here!
        // This field is currently kept for API compatibility.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub job: Option<SparkApplicationJobRoleType>,

        /// The driver role specifies the configuration that, together with the driver pod template, is used by
        /// Spark to create driver pods.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub driver: Option<SparkApplicationDriverRoleType>,

        /// The executor role specifies the configuration that, together with the driver pod template, is used by
        /// Spark to create the executor pods.
        /// This is RoleGroup instead of plain CommonConfiguration because it needs to allow for the number of replicas.
        /// to be specified.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub executor: Option<SparkApplicationExecutorRoleType>,

        /// A map of key/value strings that will be passed directly to spark-submit.
        #[serde(default)]
        pub spark_conf: HashMap<String, String>,

        /// Job dependencies: a list of python packages that will be installed via pip, a list of packages
        /// or repositories that is passed directly to spark-submit, or a list of excluded packages
        /// (also passed directly to spark-submit).
        #[serde(default)]
        pub deps: JobDependencies,

        /// Configure an S3 connection that the SparkApplication has access to.
        /// Read more in the [Spark S3 usage guide](DOCS_BASE_URL_PLACEHOLDER/spark-k8s/usage-guide/s3).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub s3connection: Option<s3::v1alpha1::InlineConnectionOrReference>,

        /// Arguments passed directly to the job artifact.
        #[serde(default)]
        pub args: Vec<String>,

        /// A list of volumes that can be made available to the job, driver or executors via their volume mounts.
        #[serde(default)]
        #[schemars(schema_with = "raw_object_list_schema")]
        pub volumes: Vec<Volume>,

        /// A list of environment variables that will be set in the job pod and the driver and executor
        /// pod templates.
        #[serde(default)]
        pub env: Vec<EnvVar>,

        /// The log file directory definition used by the Spark history server.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub log_file_directory: Option<LogFileDirectorySpec>,

        /// Emit [OpenLineage](https://openlineage.io/) lineage events for this application.
        /// The OpenLineage Spark listener runs on the driver and describes the whole application,
        /// so this is application-scoped config (not per driver/executor role).
        /// The backend connection is either inlined or references an `OpenLineageConnection` resource.
        /// See the [OpenLineage usage guide](DOCS_BASE_URL_PLACEHOLDER/spark-k8s/usage-guide/openlineage).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub lineage: Option<SparkLineageConfig>,
    }

    /// OpenLineage configuration of a `SparkApplication`: the shared OpenLineage config, plus
    /// Spark specific settings.
    #[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct SparkLineageConfig {
        #[serde(flatten)]
        pub open_lineage: openlineage::v1alpha1::OpenLineageConfig,

        /// A stable OpenLineage application (job) name. Setting this prevents fragmented run
        /// history. If not set (or empty), the name resolves to `spark.app.name` from `sparkConf`
        /// and then to the name of the `SparkApplication`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub app_name: Option<String>,
    }

    #[derive(Clone, Debug, Default, Deserialize, JsonSchema, PartialEq, Serialize, Merge)]
    pub struct ConfigOverrides {
        #[serde(default, rename = "spark-env.sh")]
        pub spark_env_sh: KeyValueConfigOverrides,

        #[serde(default, rename = "security.properties")]
        pub security_properties: KeyValueConfigOverrides,
    }
}

impl v1alpha1::SparkApplication {
    /// Returns if this [`SparkApplication`] has already created a Kubernetes Job doing the actual `spark-submit`.
    ///
    /// This is needed because Kubernetes will remove the succeeded Job after some time. When the spark-k8s-operator is
    /// restarted it would re-create the Job, resulting in the Spark job running multiple times. This function assumes
    /// that the [`SparkApplication`]'s status will always be set when the Kubernetes Job is created. It therefore
    /// checks if the status is set to determine if the Job was already created in the past.
    ///
    /// See the bug report [#457](https://github.com/stackabletech/spark-k8s-operator/issues/457) for details.
    pub fn k8s_job_has_been_created(&self) -> bool {
        self.status
            .as_ref()
            .map(|s| !s.phase.is_empty())
            .unwrap_or_default()
    }

    pub fn submit_job_config_map_name(&self) -> String {
        format!("{app_name}-submit-job", app_name = self.name_any())
    }

    pub fn pod_template_config_map_name(&self, role: SparkApplicationRole) -> String {
        format!(
            "{app_name}-{role}-pod-template",
            app_name = self.name_any(),
            role = role.as_ref()
        )
    }

    pub fn application_artifact(&self) -> &str {
        self.spec.main_application_file.as_ref()
    }

    pub fn requirements(&self) -> Option<String> {
        if !self.spec.deps.requirements.is_empty() {
            return Some(self.spec.deps.requirements.join(" "));
        }
        None
    }

    pub fn packages(&self) -> Vec<String> {
        self.spec.deps.packages.clone()
    }

    // Returns a list of volumes common to all application roles: job, driver and executor.
    pub fn volumes(
        &self,
        s3conn: &Option<s3::v1alpha1::ConnectionSpec>,
        logdir: &Option<ResolvedLogDir>,
        log_config_map: Option<&str>,
        requested_secret_lifetime: &Duration,
        open_lineage_conn: Option<&openlineage::ResolvedOpenLineageConnection>,
    ) -> Result<Vec<Volume>, Error> {
        // Collect the volumes in a map keyed by name to avoid duplicates.
        // Duplicates can happen when the the S3 credentials volume and the history server log directory use the same secret class.
        let mut result = BTreeMap::new();

        if self.spec.image.is_some() {
            result.insert(
                VOLUME_MOUNT_NAME_JOB.to_string(),
                VolumeBuilder::new(VOLUME_MOUNT_NAME_JOB.as_ref())
                    .empty_dir(EmptyDirVolumeSource::default())
                    .build(),
            );
        }

        if self.requirements().is_some() {
            result.insert(
                VOLUME_MOUNT_NAME_REQ.to_string(),
                VolumeBuilder::new(VOLUME_MOUNT_NAME_REQ.as_ref())
                    .empty_dir(EmptyDirVolumeSource::default())
                    .build(),
            );
        }

        if let Some(s3::v1alpha1::ConnectionSpec {
            credentials: Some(secret_class_volume),
            ..
        }) = s3conn
        {
            let volume_name = &secret_class_volume.secret_class;
            result.insert(
                volume_name.clone(),
                secret_class_volume
                    .to_volume(
                        volume_name,
                        // We need the (private) S3 credentials.
                        // Usually a SecretClass with the k8sSearch backend is used. This backend
                        // does not support the annotation `secrets.stackable.tech/provision-parts`
                        // and the value of the `provision_parts` parameter does actually not
                        // matter.
                        SecretClassVolumeProvisionParts::PublicPrivate,
                    )
                    .context(S3CredentialsVolumeBuildSnafu)?,
            );
        }

        if let Some(log_dir) = logdir.as_ref()
            && let Some(volume) = log_dir.credentials_volume().context(ConfigureLogDirSnafu)?
        {
            result.insert(volume.name.clone(), volume);
        }

        if let Some(log_config_map) = log_config_map {
            result.insert(
                VOLUME_MOUNT_NAME_LOG_CONFIG.to_string(),
                VolumeBuilder::new(VOLUME_MOUNT_NAME_LOG_CONFIG.as_ref())
                    .with_config_map(log_config_map)
                    .build(),
            );
        }
        // This volume is also used by the containerdebug process so it must always be there.
        result.insert(
            VOLUME_MOUNT_NAME_LOG.to_string(),
            VolumeBuilder::new(VOLUME_MOUNT_NAME_LOG.as_ref())
                .with_empty_dir(
                    None::<String>,
                    Some(product_logging::framework::calculate_log_volume_size_limit(
                        &[MAX_SPARK_LOG_FILES_SIZE, MAX_INIT_LOG_FILES_SIZE],
                    )),
                )
                .build(),
        );

        if !self.packages().is_empty() {
            result.insert(
                VOLUME_MOUNT_NAME_IVY2.to_string(),
                VolumeBuilder::new(VOLUME_MOUNT_NAME_IVY2.as_ref())
                    .empty_dir(EmptyDirVolumeSource::default())
                    .build(),
            );
        }
        if let Some(cert_secrets) = tlscerts::tls_secret_names(s3conn, logdir, open_lineage_conn) {
            result.insert(
                STACKABLE_TRUST_STORE_NAME.to_string(),
                VolumeBuilder::new(STACKABLE_TRUST_STORE_NAME)
                    .with_empty_dir(None::<String>, Some(Quantity("5Mi".to_string())))
                    .build(),
            );
            for cert_secret in cert_secrets {
                result.insert(
                    cert_secret.to_string(),
                    VolumeBuilder::new(cert_secret)
                        .ephemeral(
                            SecretOperatorVolumeSourceBuilder::new(
                                cert_secret,
                                // We only need the truststore to validate the S3 certificates.
                                SecretClassVolumeProvisionParts::Public,
                            )
                            .with_format(SecretFormat::TlsPkcs12)
                            .with_auto_tls_cert_lifetime(*requested_secret_lifetime)
                            .build()
                            .context(TlsCertSecretClassVolumeBuildSnafu)?,
                        )
                        .build(),
                );
            }
        }

        // Finally add the user specified volumes. These should overwrite any volumes with the same name that we have added above.
        result.extend(
            self.spec
                .volumes
                .iter()
                .map(|v| (v.name.clone(), v.clone())),
        );

        Ok(result.into_values().collect())
    }

    /// Return the volume mounts for the spark-submit pod.
    ///
    /// These volume mounts are assembled from:
    /// * two pod template CMs for the driver and executors
    /// * volume mounts for accessing applications stored in S3 buckets
    /// * S3 credentials
    /// * S3 verification certificates
    /// * python packages (razvan: this was also a mistake since these packages are not used here.)
    /// * volume mounts additional java packages
    /// * finally user specified volume maps in `spec.job`.
    ///
    pub fn spark_job_volume_mounts(
        &self,
        s3conn: &Option<s3::v1alpha1::ConnectionSpec>,
        logdir: &Option<ResolvedLogDir>,
        open_lineage_conn: Option<&openlineage::ResolvedOpenLineageConnection>,
    ) -> Vec<VolumeMount> {
        let mut tmpl_mounts = vec![
            VolumeMount {
                name: VOLUME_MOUNT_NAME_DRIVER_POD_TEMPLATES.to_string(),
                mount_path: VOLUME_MOUNT_PATH_DRIVER_POD_TEMPLATES.into(),
                ..VolumeMount::default()
            },
            VolumeMount {
                name: VOLUME_MOUNT_NAME_EXECUTOR_POD_TEMPLATES.to_string(),
                mount_path: VOLUME_MOUNT_PATH_EXECUTOR_POD_TEMPLATES.into(),
                ..VolumeMount::default()
            },
        ];

        tmpl_mounts =
            self.add_common_volume_mounts(tmpl_mounts, s3conn, logdir, false, open_lineage_conn);

        if let Some(CommonConfiguration {
            config:
                SubmitConfigFragment {
                    volume_mounts:
                        Some(VolumeMounts {
                            volume_mounts: job_vm,
                        }),
                    ..
                },
            ..
        }) = &self.spec.job
        {
            tmpl_mounts.extend(job_vm.clone());
        }

        tmpl_mounts
    }

    fn add_common_volume_mounts(
        &self,
        mut mounts: Vec<VolumeMount>,
        s3conn: &Option<s3::v1alpha1::ConnectionSpec>,
        logdir: &Option<ResolvedLogDir>,
        logging_enabled: bool,
        open_lineage_conn: Option<&openlineage::ResolvedOpenLineageConnection>,
    ) -> Vec<VolumeMount> {
        if self.spec.image.is_some() {
            mounts.push(VolumeMount {
                name: VOLUME_MOUNT_NAME_JOB.to_string(),
                mount_path: VOLUME_MOUNT_PATH_JOB.into(),
                ..VolumeMount::default()
            });
        }
        if self.requirements().is_some() {
            mounts.push(VolumeMount {
                name: VOLUME_MOUNT_NAME_REQ.to_string(),
                mount_path: VOLUME_MOUNT_PATH_REQ.into(),
                ..VolumeMount::default()
            });
        }

        if let Some(s3::v1alpha1::ConnectionSpec {
            credentials: Some(secret_class_volume),
            ..
        }) = s3conn
        {
            let secret_class_name = secret_class_volume.secret_class.clone();
            let secret_dir = format!("{S3_SECRET_DIR_NAME}/{secret_class_name}");

            mounts.push(VolumeMount {
                name: secret_class_name,
                mount_path: secret_dir,
                ..VolumeMount::default()
            });
        }

        if let Some(vm) = logdir.as_ref().and_then(|o| o.credentials_volume_mount()) {
            mounts.push(vm);
        }

        if logging_enabled {
            mounts.push(VolumeMount {
                name: VOLUME_MOUNT_NAME_LOG_CONFIG.to_string(),
                mount_path: VOLUME_MOUNT_PATH_LOG_CONFIG.into(),
                ..VolumeMount::default()
            });
        }

        // This is used at least by the containerdebug process.
        // The volume is always there.
        mounts.push(VolumeMount {
            name: VOLUME_MOUNT_NAME_LOG.to_string(),
            mount_path: VOLUME_MOUNT_PATH_LOG.into(),
            ..VolumeMount::default()
        });

        if !self.packages().is_empty() {
            mounts.push(VolumeMount {
                name: VOLUME_MOUNT_NAME_IVY2.to_string(),
                mount_path: VOLUME_MOUNT_PATH_IVY2.into(),
                ..VolumeMount::default()
            });
        }
        if let Some(cert_secrets) = tlscerts::tls_secret_names(s3conn, logdir, open_lineage_conn) {
            mounts.push(VolumeMount {
                name: STACKABLE_TRUST_STORE_NAME.into(),
                mount_path: STACKABLE_TRUST_STORE.into(),
                ..VolumeMount::default()
            });
            for cert_secret in cert_secrets {
                let secret_dir = format!("{STACKABLE_MOUNT_PATH_TLS}/{cert_secret}");
                mounts.push(VolumeMount {
                    name: cert_secret.to_string(),
                    mount_path: secret_dir,
                    ..VolumeMount::default()
                });
            }
        }

        mounts
    }

    /// True when OpenLineage emission is configured for this application. OpenLineage is off exactly
    /// when the `lineage` block is absent — its presence is the enable switch.
    pub fn lineage_enabled(&self) -> bool {
        self.spec.lineage.is_some()
    }

    pub fn build_command(
        &self,
        s3conn: &Option<s3::v1alpha1::ConnectionSpec>,
        log_dir: &Option<ResolvedLogDir>,
        spark_image: &ResolvedProductImage,
        open_lineage_conn: Option<&openlineage::ResolvedOpenLineageConnection>,
        containerdebug: &ValidatedContainerdebugConfig,
    ) -> Result<Vec<String>, Error> {
        // mandatory properties
        let mode = &self.spec.mode;
        let name = self.metadata.name.clone().context(ObjectHasNoNameSnafu)?;

        // Commands needed to build the p12 trust store from the secret class certs configured for
        // S3 connections, the log directory, and the OpenLineage backend connection.
        let build_truststore_commands =
            match tlscerts::tls_secret_names(s3conn, log_dir, open_lineage_conn) {
                Some(cert_secrets) => {
                    let mut build_truststore_str =
                        vec![tlscerts::convert_system_trust_store_to_pkcs12()];
                    build_truststore_str
                        .extend(cert_secrets.into_iter().map(tlscerts::import_truststore));
                    format!("{};", build_truststore_str.join(" && "))
                }
                None => "".to_string(),
            };

        let mut submit_cmd = vec![
            "/stackable/spark/bin/spark-submit".to_string(),
            "--verbose".to_string(),
            "--master k8s://https://${KUBERNETES_SERVICE_HOST}:${KUBERNETES_SERVICE_PORT_HTTPS}"
                .to_string(),
            format!("--deploy-mode {mode}"),
            format!("--name {name}"),
            format!(
                "--conf spark.kubernetes.driver.podTemplateFile={VOLUME_MOUNT_PATH_DRIVER_POD_TEMPLATES}/{POD_TEMPLATE_FILE}"
            ),
            format!(
                "--conf spark.kubernetes.executor.podTemplateFile={VOLUME_MOUNT_PATH_EXECUTOR_POD_TEMPLATES}/{POD_TEMPLATE_FILE}"
            ),
            format!(
                "--conf spark.kubernetes.driver.podTemplateContainerName={container_name}",
                container_name = SparkContainer::Spark.name()
            ),
            format!(
                "--conf spark.kubernetes.executor.podTemplateContainerName={container_name}",
                container_name = SparkContainer::Spark.name()
            ),
            format!(
                "--conf spark.kubernetes.namespace={}",
                self.metadata.namespace.as_ref().context(NoNamespaceSnafu)?
            ),
            format!(
                "--conf spark.kubernetes.driver.container.image={}",
                spark_image.image
            ),
            format!(
                "--conf spark.kubernetes.executor.container.image={}",
                spark_image.image
            ),
            format!(
                "--conf spark.driver.defaultJavaOptions=-Dlog4j.configurationFile={VOLUME_MOUNT_PATH_LOG_CONFIG}/{LOG4J2_CONFIG_FILE}"
            ),
            "--conf spark.driver.extraClassPath=/stackable/spark/extra-jars/*".to_owned(),
            format!(
                "--conf spark.executor.defaultJavaOptions=-Dlog4j.configurationFile={VOLUME_MOUNT_PATH_LOG_CONFIG}/{LOG4J2_CONFIG_FILE}"
            ),
            "--conf spark.executor.extraClassPath=/stackable/spark/extra-jars/*".to_owned(),
        ];

        // See https://spark.apache.org/docs/latest/running-on-kubernetes.html#dependency-management
        // for possible S3 related properties
        if let Some(s3conn) = s3conn.as_ref() {
            submit_cmd.push(format!(
                "--conf spark.hadoop.fs.s3a.endpoint=\"{}\"",
                s3conn.endpoint().context(ConfigureS3ConnectionSnafu)?
            ));
            submit_cmd.push(format!(
                "--conf spark.hadoop.fs.s3a.path.style.access={}",
                s3conn.access_style == s3::v1alpha1::S3AccessStyle::Path
            ));
            submit_cmd.push(format!(
                "--conf spark.hadoop.fs.s3a.endpoint.region=\"{region_name}\"",
                region_name = s3conn.region.name
            ));
            if let Some(credentials) = &s3conn.credentials {
                let secret_class_name = credentials.secret_class.clone();
                let secret_dir = format!("{S3_SECRET_DIR_NAME}/{secret_class_name}");

                // We don't use the credentials at all here but assume they are available
                submit_cmd.push(format!(
                    "--conf spark.hadoop.fs.s3a.access.key=\"$(cat {secret_dir}/{ACCESS_KEY_ID})\""
                ));
                submit_cmd.push(format!(
                    "--conf spark.hadoop.fs.s3a.secret.key=\"$(cat {secret_dir}/{SECRET_ACCESS_KEY})\""
                ));
                submit_cmd.push("--conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider".to_string());
            } else {
                submit_cmd.push("--conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.AnonymousAWSCredentialsProvider".to_string());
            }
        }

        let (driver_extra_java_options, executor_extra_java_options) =
            construct_extra_java_options(self, s3conn, log_dir, open_lineage_conn);
        submit_cmd.extend(vec![
            format!("--conf spark.driver.extraJavaOptions=\"{driver_extra_java_options}\""),
            format!("--conf spark.executor.extraJavaOptions=\"{executor_extra_java_options}\""),
        ]);

        // repositories and packages arguments
        if !self.spec.deps.repositories.is_empty() {
            submit_cmd.extend(vec![format!(
                "--repositories {}",
                self.spec.deps.repositories.join(",")
            )]);
        }

        if !self.spec.deps.packages.is_empty() {
            submit_cmd.extend(vec![format!(
                "--conf spark.jars.packages={}",
                self.spec.deps.packages.join(",")
            )]);
        }

        // Enable Prometheus metrics export
        submit_cmd.extend(vec![
            "--conf spark.metrics.conf.\\*.sink.prometheusServlet.class=org.apache.spark.metrics.sink.PrometheusServlet".to_string(),
            "--conf spark.metrics.conf.\\*.sink.prometheusServlet.path=/metrics/prometheus".to_string(),
            "--conf spark.ui.prometheus.enabled=true".to_string(),
            "--conf spark.sql.streaming.metricsEnabled=true".to_string(),
        ]);

        // some command elements need to be initially stored in a map (to allow overwrites) and
        // then added to the vector once complete.
        let mut submit_conf: BTreeMap<String, String> = BTreeMap::new();

        // Disable this. We subtract this factor out of the resource requests ourselves
        // when computing the Spark memory properties below. We do this to because otherwise
        // Spark computes and applies different container memory limits than the ones the
        // user has provided.
        // It can be overwritten by the user with the "sparkConf" property.
        submit_conf.insert(
            "spark.kubernetes.memoryOverheadFactor".to_string(),
            "0.0".to_string(),
        );

        // Spark generates the secret and passes it to the executors itself.
        // It can be overwritten by the user with the "sparkConf" property.
        submit_conf.insert(SPARK_AUTHENTICATE.to_string(), "true".to_string());

        submit_conf.insert(
            "spark.kubernetes.container.image.pullPolicy".to_string(),
            spark_image.image_pull_policy.clone(),
        );

        resources_to_driver_props(
            self.spec.main_class.is_some(),
            &self.driver_config()?,
            &mut submit_conf,
        )?;
        resources_to_executor_props(
            self.spec.main_class.is_some(),
            &self.executor_config()?,
            &mut submit_conf,
        )?;

        if let Some(RoleGroup {
            replicas: Some(replicas),
            ..
        }) = &self.spec.executor
        {
            submit_conf.insert("spark.executor.instances".to_string(), replicas.to_string());
        }

        if let Some(log_dir) = log_dir {
            submit_conf.extend(
                log_dir
                    .application_spark_config()
                    .context(ConfigureLogDirSnafu)?,
            );
        }

        if !self.packages().is_empty() {
            submit_cmd.push(format!("--conf spark.jars.ivy={VOLUME_MOUNT_PATH_IVY2}"))
        }

        // OpenLineage: inject the transport + job-name config that can be overridden by the user's
        // `sparkConf` (so it goes in BEFORE the merge below). The two append-merge keys
        // (`spark.jars`, `spark.extraListeners`) are handled AFTER the merge so a user value is
        // combined with — not clobbered by — ours. See the OpenLineage usage guide.
        if let Some(lineage) = &self.spec.lineage {
            // The backend connection is resolved (inline or referenced) before `build_command`.
            // The transport type is always `http` (the OpenLineage HTTP transport); the URL scheme
            // it points at is `https` when the connection configures TLS server verification.
            //
            // When authentication is configured (the connection sets `credentialsSecretName`), the
            // transport is delivered entirely via `OPENLINEAGE__` env vars instead (see `env`) — it
            // MUST come from a single source, or OpenLineage drops the env-provided `auth`. So skip
            // the `--conf` transport in that case.
            if let Some(connection) = open_lineage_conn
                && crate::lineage::http_transport(connection)
                    .credentials_secret_name
                    .is_none()
            {
                let http = crate::lineage::http_transport(connection);
                submit_conf.insert(
                    "spark.openlineage.transport.type".to_string(),
                    "http".to_string(),
                );
                submit_conf.insert(
                    "spark.openlineage.transport.url".to_string(),
                    transport_base_url(http),
                );
                submit_conf.insert(
                    "spark.openlineage.transport.endpoint".to_string(),
                    http.path.clone(),
                );
            }

            submit_conf.insert(
                "spark.openlineage.namespace".to_string(),
                lineage.open_lineage.namespace.clone(),
            );

            // Stable job name — fixes the intermittent `unknown` bug (see the usage guide).
            submit_conf.insert(
                "spark.openlineage.appName".to_string(),
                self.resolved_lineage_app_name()?,
            );
        }

        // conf arguments: these should follow - and thus override - values set from resource limits above
        submit_conf.extend(self.spec.spark_conf.clone());

        // OpenLineage append-merge keys: combine our values with any user-provided ones (already
        // merged into `submit_conf` above) so neither clobbers the other.
        if self.lineage_enabled() {
            append_conf_csv(
                &mut submit_conf,
                "spark.extraListeners",
                OPENLINEAGE_LISTENER_CLASS,
            );
            // Reference the stable symlink the image maintains; it points at the correct
            // Scala/version build for this image (2.13 on Spark 4.x, 2.12 on Spark 3.5.x), so the
            // operator needs to track neither the jar version nor its Scala suffix.
            append_conf_csv(&mut submit_conf, "spark.jars", OPENLINEAGE_JAR_LOCAL_URI);
        }

        // ...before being added to the command collection
        for (key, value) in submit_conf {
            submit_cmd.push(format!("--conf \"{key}={value}\""));
        }

        submit_cmd.extend(
            self.spec
                .main_class
                .clone()
                .map(|mc| format!("--class {mc}")),
        );

        let artifact = self.application_artifact();
        submit_cmd.push(artifact.to_string());

        submit_cmd.extend(self.spec.args.clone());

        // The log directory is created here, because `FILE_LOG_MAX_FILES` makes the telemetry
        // library prune old log files before it creates the first one, which complains about the
        // directory not existing yet.
        let mut command = vec![format!(
            "mkdir --parents \"${file_log_directory}\" || true",
            file_log_directory = FILE_LOG_DIRECTORY.as_ref()
        )];
        command.extend(containerdebug.background_command(VOLUME_MOUNT_PATH_LOG));
        command.extend([
            build_truststore_commands,
            // xtrace prints expanded credentials, `--verbose` prints the config redacted
            "set +x".to_string(),
            "echo 'Running \"spark-submit [...]\", which is not shown as it can contain credentials'".to_string(),
            submit_cmd.join(" "),
        ]);
        Ok(command)
    }

    /// The base environment for the submit, driver and executor containers: the user-defined
    /// `spec.env` entries plus the environment variables set by the operator.
    ///
    /// Driver-only variables (the OpenLineage transport) are added separately by
    /// [`Self::with_openlineage_transport_env`].
    ///
    /// The role-specific `envOverrides` are merged on top in [`Self::merged_env`], so they take
    /// precedence over everything set here.
    pub fn env(
        &self,
        s3conn: &Option<s3::v1alpha1::ConnectionSpec>,
        logdir: &Option<ResolvedLogDir>,
        open_lineage_conn: Option<&openlineage::ResolvedOpenLineageConnection>,
    ) -> Result<EnvVarSet, Error> {
        // The CRD accepts raw `EnvVar` objects in `spec.env`, so the names are only validated
        // here.
        let mut env = EnvVarSet::new();
        for env_var in self.spec.env.clone() {
            env = env
                .with_env_var(env_var)
                .context(ParseSparkEnvVarNameSnafu)?;
        }

        // These env variables configure the `containerdebug` process, which runs in the background
        // of the `spark` container of the submit, driver and executor Pods. It is started per role,
        // by the submit command and by the `_STACKABLE_PRE_HOOK` of the driver and executor Pod
        // templates.
        // - `FILE_LOG_DIRECTORY` - is the location where tracing information from the process is
        // written. It must be exactly one level below the log directory, because the Vector agent
        // derives the container name from that path segment. The rotation is opt-in, so without
        // the other two variables the file would grow unbounded.
        env = env
            .with_value(
                &FILE_LOG_DIRECTORY,
                concatcp!(VOLUME_MOUNT_PATH_LOG, "/containerdebug"),
            )
            .with_value(&FILE_LOG_ROTATION_PERIOD, "hourly")
            .with_value(&FILE_LOG_MAX_FILES, "2");

        if self.requirements().is_some() {
            env = env.with_value(
                &PYTHONPATH,
                format!("$SPARK_HOME/python:{VOLUME_MOUNT_PATH_REQ}:$PYTHONPATH"),
            );
        }
        if tlscerts::tls_secret_names(s3conn, logdir, open_lineage_conn).is_some() {
            env = env.with_value(
                &STACKABLE_TLS_STORE_PASSWORD_ENV,
                STACKABLE_TLS_STORE_PASSWORD,
            );
        }
        Ok(env)
    }

    /// Adds the OpenLineage HTTP transport environment variables to `env`, the environment of the
    /// containers that run the driver JVM.
    ///
    /// The listener only runs in the driver JVM, so executors do not need the transport,
    /// and must not get the token.
    pub fn with_openlineage_transport_env(
        &self,
        mut env: EnvVarSet,
        open_lineage_conn: Option<&openlineage::ResolvedOpenLineageConnection>,
    ) -> Result<EnvVarSet, Error> {
        if let Some(connection) = open_lineage_conn {
            let http = crate::lineage::http_transport(connection);
            if let Some(secret_name) = &http.credentials_secret_name {
                for env_var in openlineage_transport_env_vars(
                    &transport_base_url(http),
                    &http.path,
                    secret_name,
                ) {
                    env = env
                        .with_env_var(env_var)
                        .context(ParseSparkEnvVarNameSnafu)?;
                }
            }
        }
        Ok(env)
    }

    pub fn submit_config(&self) -> Result<SubmitConfig, Error> {
        if let Some(CommonConfiguration { mut config, .. }) = self.spec.job.clone() {
            config.merge(&SubmitConfig::default_config());
            fragment::validate(config).context(FragmentValidationFailureSnafu)
        } else {
            fragment::validate(SubmitConfig::default_config())
                .context(FragmentValidationFailureSnafu)
        }
    }

    pub fn driver_config(&self) -> Result<RoleConfig, Error> {
        if let Some(CommonConfiguration { mut config, .. }) = self.spec.driver.clone() {
            config.merge(&RoleConfig::default_config());
            fragment::validate(config).context(FragmentValidationFailureSnafu)
        } else {
            fragment::validate(RoleConfig::default_config()).context(FragmentValidationFailureSnafu)
        }
    }

    pub fn executor_config(&self) -> Result<RoleConfig, Error> {
        if let Some(RoleGroup {
            config: CommonConfiguration { mut config, .. },
            ..
        }) = self.spec.executor.clone()
        {
            config.merge(&RoleConfig::default_config());
            fragment::validate(config).context(FragmentValidationFailureSnafu)
        } else {
            fragment::validate(RoleConfig::default_config()).context(FragmentValidationFailureSnafu)
        }
    }

    pub fn pod_overrides(&self, role: SparkApplicationRole) -> Option<PodTemplateSpec> {
        match role {
            SparkApplicationRole::Submit => self.spec.job.clone().map(|j| j.pod_overrides),
            SparkApplicationRole::Driver => self.spec.driver.clone().map(|d| d.pod_overrides),
            SparkApplicationRole::Executor => {
                self.spec.executor.clone().map(|r| r.config.pod_overrides)
            }
        }
    }

    /// The given base environment with the role-specific `envOverrides` merged on top.
    ///
    /// The overrides are merged in last so that they override any operator-set environment
    /// variable. Callers must therefore add every operator-set environment variable to `env`
    /// rather than appending it to the container afterwards.
    pub fn merged_env(&self, role: SparkApplicationRole, env: EnvVarSet) -> EnvVarSet {
        let role_env_overrides = match role {
            SparkApplicationRole::Submit => self.spec.job.as_ref().map(|j| &j.env_overrides),
            SparkApplicationRole::Driver => self.spec.driver.as_ref().map(|d| &d.env_overrides),
            SparkApplicationRole::Executor => {
                self.spec.executor.as_ref().map(|e| &e.config.env_overrides)
            }
        };

        match role_env_overrides {
            Some(env_overrides) => env.merge(env_overrides.clone().into()),
            None => env,
        }
    }

    pub fn retry_on_failure_count(&self) -> i32 {
        let effective_retry_on_failure_count = self
            .spec
            .job
            .as_ref()
            .map(|common_config| common_config.config.clone())
            .and_then(|config| config.retry_on_failure_count)
            .unwrap_or(DEFAULT_SUBMIT_JOB_RETRY_ON_FAILURE_COUNT);
        effective_retry_on_failure_count as i32
    }
}

/// CPU Limits can be defined as integer, decimal, or unitised values (see
/// <https://kubernetes.io/docs/tasks/configure-pod-container/assign-cpu-resource/#cpu-units>)
/// of which only "m" (milli-units) is allowed. The parsed value will be rounded up to the next
/// integer value.
// TODO: Move to operator-rs when needed in multiple operators
fn cores_from_quantity(q: String) -> Result<String, Error> {
    let start_of_unit = q.find('m');
    let cores = if let Some(start_of_unit) = start_of_unit {
        let (prefix, _) = q.split_at(start_of_unit);
        (prefix
            .parse::<f32>()
            .map_err(|_| Error::FailedParseToFloatConversion)?
            / 1000.0)
            .ceil()
    } else {
        q.parse::<f32>()
            .map_err(|_| Error::FailedParseToFloatConversion)?
            .ceil()
    };
    Ok((cores as u32).to_string())
}

/// A memory overhead will be applied using a factor of 0.1 (JVM jobs) or 0.4 (non-JVM jobs),
/// being not less than MIN_MEMORY_OVERHEAD. This implies that `limit` must be greater than
/// `MIN_MEMORY_OVERHEAD`
/// The resource limit should keep this transparent by reducing the
/// declared memory limit accordingly.
fn subtract_spark_memory_overhead(for_java: bool, limit: &Quantity) -> Result<String, Error> {
    // determine job-type using class name: scala/java will declare an application and main class;
    // R and python will just declare the application name/file (for python this could be .zip/.py/.egg).
    // Spark itself just checks the application name - See e.g.
    // https://github.com/apache/spark/blob/01c7a46f24fb4bb4287a184a3d69e0e5c904bc50/core/src/main/scala/org/apache/spark/deploy/SparkSubmit.scala#L1092
    let non_jvm_factor = if for_java {
        //self.spec.main_class.is_some() {
        1.0 / (1.0 + JVM_OVERHEAD_FACTOR)
    } else {
        1.0 / (1.0 + NON_JVM_OVERHEAD_FACTOR)
    };

    let original_memory = MemoryQuantity::try_from(limit)
        .context(FailedToConvertJavaHeapSnafu {
            unit: BinaryMultiple::Mebi.to_java_memory_unit(),
        })?
        .scale_to(BinaryMultiple::Mebi)
        .floor()
        .value as u32;

    if MIN_MEMORY_OVERHEAD > original_memory {
        tracing::warn!(
            "Skip memory overhead since not enough memory ({original_memory}m). At least {MIN_MEMORY_OVERHEAD}m required"
        );
        return Ok(format!("{original_memory}m"));
    }

    let reduced_memory =
        (MemoryQuantity::try_from(limit).context(FailedToConvertJavaHeapSnafu {
            unit: BinaryMultiple::Mebi.to_java_memory_unit(),
        })? * non_jvm_factor)
            .scale_to(BinaryMultiple::Mebi)
            .floor()
            .value as u32;

    let deduction = max(MIN_MEMORY_OVERHEAD, original_memory - reduced_memory);

    tracing::debug!(
        "subtract_spark_memory_overhead: original_memory ({original_memory}) - deduction ({deduction})"
    );
    Ok(format!("{}m", original_memory - deduction))
}

/// Translate resource limits to Spark config properties.
/// Spark will use these and *ignore* the resource limits in pod templates entirely.
fn resources_to_driver_props(
    for_java: bool,
    driver_config: &RoleConfig,
    props: &mut BTreeMap<String, String>,
) -> Result<(), Error> {
    if let Resources {
        cpu: CpuLimits {
            min: Some(min),
            max: Some(max),
        },
        ..
    } = &driver_config.resources
    {
        let driver_cores = cores_from_quantity(max.0.clone())?;
        // take rounded value for driver.cores but actual values for the pod
        props.insert("spark.driver.cores".to_string(), driver_cores.clone());
        props.insert(
            "spark.kubernetes.driver.request.cores".to_string(),
            min.0.clone(),
        );
        props.insert(
            "spark.kubernetes.driver.limit.cores".to_string(),
            max.0.clone(),
        );
    }

    if let Resources {
        memory: MemoryLimits {
            limit: Some(limit), ..
        },
        ..
    } = &driver_config.resources
    {
        let memory = subtract_spark_memory_overhead(for_java, limit)?;
        props.insert("spark.driver.memory".to_string(), memory);
    }

    Ok(())
}

/// Translate resource limits to Spark config properties.
/// Spark will use these and *ignore* the resource limits in pod templates entirely.
fn resources_to_executor_props(
    for_java: bool,
    executor_config: &RoleConfig,
    props: &mut BTreeMap<String, String>,
) -> Result<(), Error> {
    if let Resources {
        cpu: CpuLimits {
            min: Some(min),
            max: Some(max),
        },
        ..
    } = &executor_config.resources
    {
        let executor_cores = cores_from_quantity(max.0.clone())?;
        // take rounded value for executor.cores (to determine the parallelism) but actual values for the pod
        props.insert("spark.executor.cores".to_string(), executor_cores.clone());
        props.insert(
            "spark.kubernetes.executor.request.cores".to_string(),
            min.0.clone(),
        );
        props.insert(
            "spark.kubernetes.executor.limit.cores".to_string(),
            max.0.clone(),
        );
    }

    if let Resources {
        memory: MemoryLimits {
            limit: Some(limit), ..
        },
        ..
    } = &executor_config.resources
    {
        let memory = subtract_spark_memory_overhead(for_java, limit)?;
        props.insert("spark.executor.memory".to_string(), memory);
    }

    Ok(())
}

/// Create the content of the file spark-env.sh, serializing the properties as 'export {k}="{v}"'.
/// The file is sourced by the shell, so keys that are not valid shell identifiers are rejected.
/// Values are left unescaped on purpose, so that they can reference other variables.
pub fn to_spark_env_sh_string<'a, T>(properties: T) -> Result<String, Error>
where
    T: Iterator<Item = (&'a String, &'a String)>,
{
    properties
        .map(|(k, v)| {
            ensure!(is_shell_identifier(k), InvalidSparkEnvShKeySnafu { key: k });
            Ok(format!("export {k}=\"{v}\""))
        })
        .collect::<Result<Vec<String>, Error>>()
        .map(|lines| lines.join("\n"))
}

fn is_shell_identifier(key: &str) -> bool {
    let mut chars = key.chars();
    chars
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && chars.all(|char| char.is_ascii_alphanumeric() || char == '_')
}

#[cfg(test)]
mod tests {

    use std::collections::BTreeMap;

    use indoc::indoc;
    use rstest::rstest;
    use stackable_operator::{
        commons::{
            affinity::StackableAffinity,
            resources::{CpuLimits, MemoryLimits, NoRuntimeLimits, Resources},
            secret_class::SecretClassVolume,
            tls_verification::TlsClientDetails,
        },
        crd::containerdebug::{DEFAULT_INTERVAL, v1alpha1::ContainerdebugConfig},
        product_logging::spec::Logging,
        versioned::test_utils::RoundtripTestData,
    };

    use super::*;
    use crate::{crd::roles::SparkStorageConfig, test_support::assert_not_traced};

    /// The submit container starts `containerdebug` from the validated config of the submit
    /// role. The command itself is owned (and tested) by operator-rs, so only the wiring is
    /// checked here.
    #[rstest]
    #[case::enabled(ValidatedContainerdebugConfig::Enabled {
        interval: Duration::from_minutes_unchecked(10)
    })]
    #[case::disabled(ValidatedContainerdebugConfig::Disabled)]
    fn submit_command_starts_containerdebug_from_config(
        #[case] containerdebug: ValidatedContainerdebugConfig,
    ) {
        let expected = containerdebug.background_command(VOLUME_MOUNT_PATH_LOG);
        let spark_application: v1alpha1::SparkApplication =
            stackable_operator::utils::yaml_from_str_singleton_map(indoc! {r#"
                apiVersion: spark.stackable.tech/v1alpha1
                kind: SparkApplication
                metadata:
                  name: spark-example
                  namespace: default
                spec:
                  mode: cluster
                  mainApplicationFile: test.py
                  sparkImage:
                    productVersion: 3.5.8
            "#})
            .expect("invalid test SparkApplication YAML");

        let command = spark_application
            .build_command(
                &None,
                &None,
                &test_product_image(&spark_application, "3.5.8"),
                None,
                &containerdebug,
            )
            .expect("the submit command can be built");

        assert_eq!(
            command
                .iter()
                .find(|line| line.starts_with("containerdebug "))
                .cloned(),
            expected,
            "command: {command:?}"
        );
    }

    #[test]
    fn test_constants() {
        // Test that dereferencing the constants does not panic.
        let _ = *PYTHONPATH;
        let _ = *STACKABLE_PRE_HOOK;
        let _ = *STACKABLE_TLS_STORE_PASSWORD_ENV;
    }

    #[rstest]
    #[case("SPARK_HISTORY_OPTS")]
    #[case("_LEADING_UNDERSCORE")]
    #[case("TRAILING_DIGITS_123")]
    #[case("lowercase")]
    fn to_spark_env_sh_string_accepts_shell_identifiers(#[case] key: &str) {
        let overrides = BTreeMap::from([(key.to_string(), "value".to_string())]);

        assert_eq!(
            to_spark_env_sh_string(overrides.iter()).expect("the key is a valid shell identifier"),
            format!("export {key}=\"value\"")
        );
    }

    #[rstest]
    #[case("TEST_SPARK-ENV-SH")]
    #[case("1_LEADING_DIGIT")]
    #[case("WITH SPACE")]
    #[case("with.dot")]
    #[case("")]
    fn to_spark_env_sh_string_rejects_other_keys(#[case] key: &str) {
        let overrides = BTreeMap::from([(key.to_string(), "value".to_string())]);

        assert!(matches!(
            to_spark_env_sh_string(overrides.iter()),
            Err(Error::InvalidSparkEnvShKey { key: invalid }) if invalid == key
        ));
    }

    /// Values are shell-evaluated by design, so references to other variables must survive.
    #[test]
    fn to_spark_env_sh_string_leaves_values_untouched() {
        let overrides = BTreeMap::from([(
            "SPARK_HISTORY_OPTS".to_string(),
            "$SPARK_HISTORY_OPTS -Dsome.token=$SAS_TOKEN".to_string(),
        )]);

        assert_eq!(
            to_spark_env_sh_string(overrides.iter()).expect("the key is a valid shell identifier"),
            r#"export SPARK_HISTORY_OPTS="$SPARK_HISTORY_OPTS -Dsome.token=$SAS_TOKEN""#
        );
    }

    #[test]
    fn test_default_resource_limits() {
        let spark_application = yaml_serde::from_str::<v1alpha1::SparkApplication>(indoc! {"
            ---
            apiVersion: spark.stackable.tech/v1alpha1
            kind: SparkApplication
            metadata:
              name: spark-examples
            spec:
              mode: cluster
              mainApplicationFile: test.py
              sparkImage:
                productVersion: 1.2.3
        "})
        .unwrap();

        let job_resources = &spark_application.submit_config().unwrap().resources;
        assert_eq!("100m", job_resources.cpu.min.as_ref().unwrap().0);
        assert_eq!("400m", job_resources.cpu.max.as_ref().unwrap().0);

        let driver_resources = &spark_application.driver_config().unwrap().resources;
        assert_eq!("250m", driver_resources.cpu.min.as_ref().unwrap().0);
        assert_eq!("1", driver_resources.cpu.max.as_ref().unwrap().0);

        let executor_resources = &spark_application.executor_config().unwrap().resources;
        assert_eq!("250m", executor_resources.cpu.min.as_ref().unwrap().0);
        assert_eq!("1", executor_resources.cpu.max.as_ref().unwrap().0);
    }

    #[test]
    fn test_merged_resource_limits() {
        let spark_application = yaml_serde::from_str::<v1alpha1::SparkApplication>(indoc! {r#"
            ---
            apiVersion: spark.stackable.tech/v1alpha1
            kind: SparkApplication
            metadata:
              name: spark-examples
            spec:
              mode: cluster
              mainApplicationFile: test.py
              sparkImage:
                productVersion: 1.2.3
              job:
                config:
                  resources:
                    cpu:
                      min: "100m"
                      max: "200m"
                    memory:
                      limit: "1G"
              driver:
                config:
                  resources:
                    cpu:
                      min: "1"
                      max: "1300m"
                    memory:
                      limit: "512m"
              executor:
                replicas: 10
                config:
                  resources:
                    cpu:
                      min: "500m"
                      max: "1200m"
                    memory:
                      limit: "1Gi"
                    "# })
        .unwrap();

        assert_eq!(
            "200m",
            &spark_application
                .submit_config()
                .unwrap()
                .resources
                .cpu
                .max
                .unwrap()
                .0
        );
        assert_eq!(
            "1300m",
            &spark_application
                .driver_config()
                .unwrap()
                .resources
                .cpu
                .max
                .unwrap()
                .0
        );
        assert_eq!(
            "500m",
            &spark_application
                .executor_config()
                .unwrap()
                .resources
                .cpu
                .min
                .unwrap()
                .0
        );
    }

    #[test]
    fn test_role_affinities() {
        let spark_application = yaml_serde::from_str::<v1alpha1::SparkApplication>(indoc! {r#"
apiVersion: spark.stackable.tech/v1alpha1
kind: SparkApplication
metadata:
  name: spark-examples
spec:
  mode: cluster
  mainApplicationFile: test.py
  sparkImage:
    productVersion: 1.2.3
  job:
    config:
      affinity:
        nodeSelector:
          affinity-role: job
        nodeAffinity:
          preferredDuringSchedulingIgnoredDuringExecution:
            - weight: 11
              preference:
                matchExpressions:
                  - key: topology.kubernetes.io/zone
                    operator: In
                    values:
                      - fictional-zone-job
        podAffinity:
          preferredDuringSchedulingIgnoredDuringExecution:
            - weight: 21
              podAffinityTerm:
                topologyKey: kubernetes.io/hostname
                labelSelector:
                  matchLabels:
                    app.kubernetes.io/component: fictional-job
        podAntiAffinity:
          preferredDuringSchedulingIgnoredDuringExecution:
            - weight: 31
              podAffinityTerm:
                topologyKey: kubernetes.io/hostname
                labelSelector:
                  matchLabels:
                    app.kubernetes.io/component: fictional-job
  driver:
    config:
      affinity:
        nodeSelector:
          affinity-role: driver
        nodeAffinity:
          preferredDuringSchedulingIgnoredDuringExecution:
            - weight: 12
              preference:
                matchExpressions:
                  - key: topology.kubernetes.io/zone
                    operator: In
                    values:
                      - fictional-zone-driver
        podAffinity:
          preferredDuringSchedulingIgnoredDuringExecution:
            - weight: 22
              podAffinityTerm:
                topologyKey: kubernetes.io/hostname
                labelSelector:
                  matchLabels:
                    app.kubernetes.io/component: fictional-driver
        podAntiAffinity:
          preferredDuringSchedulingIgnoredDuringExecution:
            - weight: 32
              podAffinityTerm:
                topologyKey: kubernetes.io/hostname
                labelSelector:
                  matchLabels:
                    app.kubernetes.io/component: fictional-driver
  executor:
    replicas: 1
    config:
      affinity:
        nodeSelector:
          affinity-role: executor
        nodeAffinity:
          preferredDuringSchedulingIgnoredDuringExecution:
            - weight: 13
              preference:
                matchExpressions:
                  - key: topology.kubernetes.io/zone
                    operator: In
                    values:
                      - fictional-zone-executor
        podAffinity:
          preferredDuringSchedulingIgnoredDuringExecution:
            - weight: 23
              podAffinityTerm:
                topologyKey: kubernetes.io/hostname
                labelSelector:
                  matchLabels:
                    app.kubernetes.io/component: fictional-executor
        podAntiAffinity:
          preferredDuringSchedulingIgnoredDuringExecution:
            - weight: 33
              podAffinityTerm:
                topologyKey: kubernetes.io/hostname
                labelSelector:
                  matchLabels:
                    app.kubernetes.io/component: fictional-executor

                "#})
        .unwrap();

        let job_affinity = spark_application.submit_config().unwrap().affinity;
        assert_eq!(
            Some("job"),
            job_affinity
                .node_selector
                .as_ref()
                .and_then(|selectors| selectors.node_selector.get("affinity-role"))
                .map(String::as_str)
        );
        assert_eq!(
            Some(11),
            job_affinity
                .node_affinity
                .as_ref()
                .and_then(|a| a
                    .preferred_during_scheduling_ignored_during_execution
                    .as_ref())
                .and_then(|terms| terms.first())
                .map(|term| term.weight)
        );
        assert_eq!(
            Some(21),
            job_affinity
                .pod_affinity
                .as_ref()
                .and_then(|a| a
                    .preferred_during_scheduling_ignored_during_execution
                    .as_ref())
                .and_then(|terms| terms.first())
                .map(|term| term.weight)
        );
        assert_eq!(
            Some(31),
            job_affinity
                .pod_anti_affinity
                .as_ref()
                .and_then(|a| a
                    .preferred_during_scheduling_ignored_during_execution
                    .as_ref())
                .and_then(|terms| terms.first())
                .map(|term| term.weight)
        );

        let driver_affinity = spark_application.driver_config().unwrap().affinity;
        assert_eq!(
            Some("driver"),
            driver_affinity
                .node_selector
                .as_ref()
                .and_then(|selectors| selectors.node_selector.get("affinity-role"))
                .map(String::as_str)
        );
        assert_eq!(
            Some(12),
            driver_affinity
                .node_affinity
                .as_ref()
                .and_then(|a| a
                    .preferred_during_scheduling_ignored_during_execution
                    .as_ref())
                .and_then(|terms| terms.first())
                .map(|term| term.weight)
        );
        assert_eq!(
            Some(22),
            driver_affinity
                .pod_affinity
                .as_ref()
                .and_then(|a| a
                    .preferred_during_scheduling_ignored_during_execution
                    .as_ref())
                .and_then(|terms| terms.first())
                .map(|term| term.weight)
        );
        assert_eq!(
            Some(32),
            driver_affinity
                .pod_anti_affinity
                .as_ref()
                .and_then(|a| a
                    .preferred_during_scheduling_ignored_during_execution
                    .as_ref())
                .and_then(|terms| terms.first())
                .map(|term| term.weight)
        );

        let executor_affinity = spark_application.executor_config().unwrap().affinity;
        assert_eq!(
            Some("executor"),
            executor_affinity
                .node_selector
                .as_ref()
                .and_then(|selectors| selectors.node_selector.get("affinity-role"))
                .map(String::as_str)
        );
        assert_eq!(
            Some(13),
            executor_affinity
                .node_affinity
                .as_ref()
                .and_then(|a| a
                    .preferred_during_scheduling_ignored_during_execution
                    .as_ref())
                .and_then(|terms| terms.first())
                .map(|term| term.weight)
        );
        assert_eq!(
            Some(23),
            executor_affinity
                .pod_affinity
                .as_ref()
                .and_then(|a| a
                    .preferred_during_scheduling_ignored_during_execution
                    .as_ref())
                .and_then(|terms| terms.first())
                .map(|term| term.weight)
        );
        assert_eq!(
            Some(33),
            executor_affinity
                .pod_anti_affinity
                .as_ref()
                .and_then(|a| a
                    .preferred_during_scheduling_ignored_during_execution
                    .as_ref())
                .and_then(|terms| terms.first())
                .map(|term| term.weight)
        );
    }

    #[rstest]
    #[case("1800m", "2")]
    #[case("100m", "1")]
    #[case("1.5", "2")]
    #[case("2", "2")]
    fn test_quantity_to_cores(#[case] input: &str, #[case] output: &str) {
        let q = &Quantity(input.to_string());
        let cores = cores_from_quantity(q.0.clone()).unwrap();
        assert_eq!(output, cores);
    }

    #[test]
    fn test_resource_to_driver_props() {
        let driver_config = RoleConfig {
            resources: Resources {
                memory: MemoryLimits {
                    limit: Some(Quantity("128Mi".to_string())),
                    runtime_limits: NoRuntimeLimits {},
                },
                cpu: CpuLimits {
                    min: Some(Quantity("250m".to_string())),
                    max: Some(Quantity("1".to_string())),
                },
                storage: SparkStorageConfig {},
            },
            logging: Logging {
                enable_vector_agent: false,
                containers: BTreeMap::new(),
            },
            volume_mounts: Default::default(),
            affinity: StackableAffinity::default(),
            containerdebug: ContainerdebugConfig {
                enabled: true,
                interval: DEFAULT_INTERVAL,
            },
            requested_secret_lifetime: Some(Duration::from_days_unchecked(1)),
        };

        let mut props = BTreeMap::new();

        resources_to_driver_props(true, &driver_config, &mut props).expect("blubb");

        let expected: BTreeMap<String, String> = vec![
            ("spark.driver.cores".to_string(), "1".to_string()),
            ("spark.driver.memory".to_string(), "128m".to_string()),
            (
                "spark.kubernetes.driver.limit.cores".to_string(),
                "1".to_string(),
            ),
            (
                "spark.kubernetes.driver.request.cores".to_string(),
                "250m".to_string(),
            ),
        ]
        .into_iter()
        .collect();

        assert_eq!(expected, props);
    }

    #[test]
    fn test_resource_to_executor_props() {
        let executor_config = RoleConfig {
            resources: Resources {
                memory: MemoryLimits {
                    limit: Some(Quantity("512Mi".to_string())),
                    runtime_limits: NoRuntimeLimits {},
                },
                cpu: CpuLimits {
                    min: Some(Quantity("250m".to_string())),
                    max: Some(Quantity("2".to_string())),
                },
                storage: SparkStorageConfig {},
            },
            logging: Logging {
                enable_vector_agent: false,
                containers: BTreeMap::new(),
            },
            volume_mounts: Default::default(),
            affinity: StackableAffinity::default(),
            containerdebug: ContainerdebugConfig {
                enabled: true,
                interval: DEFAULT_INTERVAL,
            },
            requested_secret_lifetime: Some(Duration::from_days_unchecked(1)),
        };

        let mut props = BTreeMap::new();

        resources_to_executor_props(true, &executor_config, &mut props).expect("blubb");

        let expected: BTreeMap<String, String> = vec![
            ("spark.executor.cores".to_string(), "2".to_string()),
            ("spark.executor.memory".to_string(), "128m".to_string()), // 128 and not 512 because memory overhead is subtracted
            (
                "spark.kubernetes.executor.request.cores".to_string(),
                "250m".to_string(),
            ),
            (
                "spark.kubernetes.executor.limit.cores".to_string(),
                "2".to_string(),
            ),
        ]
        .into_iter()
        .collect();

        assert_eq!(expected, props);
    }

    #[test]
    fn test_job_volume_mounts() {
        let spark_application = yaml_serde::from_str::<v1alpha1::SparkApplication>(indoc! {r#"
            ---
            apiVersion: spark.stackable.tech/v1alpha1
            kind: SparkApplication
            metadata:
              name: spark-examples
            spec:
              mode: cluster
              mainApplicationFile: test.py
              sparkImage:
                productVersion: 1.2.3
              job:
                config:
                  volumeMounts:
                    - name: keytab
                      mountPath: /kerberos
              volumes:
                - name: keytab
                  configMap:
                    name: keytab
        "#})
        .unwrap();

        let got = spark_application.spark_job_volume_mounts(&None, &None, None);

        let expected = vec![
            VolumeMount {
                mount_path: "/stackable/spark/driver-pod-templates".into(),
                mount_propagation: None,
                name: "driver-pod-template".into(),
                ..VolumeMount::default()
            },
            VolumeMount {
                mount_path: "/stackable/spark/executor-pod-templates".into(),
                mount_propagation: None,
                name: "executor-pod-template".into(),
                ..VolumeMount::default()
            },
            VolumeMount {
                mount_path: "/stackable/log".into(),
                mount_propagation: None,
                name: "log".into(),
                ..VolumeMount::default()
            },
            VolumeMount {
                mount_path: "/kerberos".into(),
                mount_propagation: None,
                name: "keytab".into(),
                ..VolumeMount::default()
            },
        ];

        assert_eq!(got, expected);
    }

    /// Builds a `SparkApplication` from YAML and returns the assembled spark-submit command string.
    ///
    /// Test fixtures always use an inline OpenLineage connection, so the connection is extracted
    /// directly (no async `resolve()` against a k8s API) and passed to `build_command` — exactly the
    /// resolved value the controller would compute in `dereference`.
    fn build_command_with_openlineage(yaml: &str, product_version: &str) -> String {
        use stackable_operator::crd::openlineage::v1alpha1::InlineConnectionOrReference;

        // `singleton_map_recursive` so externally-tagged enums (the OpenLineage `connection`) use
        // the `inline:`/`reference:` map form that k8s/JSON uses, rather than serde_yaml's `!tag`.
        let spark_application: v1alpha1::SparkApplication =
            stackable_operator::utils::yaml_from_str_singleton_map(yaml).unwrap();
        let open_lineage_conn =
            spark_application
                .spec
                .lineage
                .as_ref()
                .map(|job| match &job.open_lineage.connection {
                    InlineConnectionOrReference::Inline(spec) => spec.clone(),
                    InlineConnectionOrReference::Reference(name) => {
                        panic!(
                            "test fixtures must use an inline connection, got reference {name:?}"
                        )
                    }
                });
        spark_application
            .build_command(
                &None,
                &None,
                &test_product_image(&spark_application, product_version),
                open_lineage_conn.as_ref(),
                &ValidatedContainerdebugConfig::Disabled,
            )
            .unwrap()
            .join(" ")
    }

    /// Resolves the product image of the application, reporting `product_version` as the resolved
    /// Spark version (the YAML fixtures use a placeholder version).
    fn test_product_image(
        spark_application: &v1alpha1::SparkApplication,
        product_version: &str,
    ) -> ResolvedProductImage {
        let mut image = spark_application
            .spec
            .spark_image
            .resolve(
                "spark-k8s",
                "oci.example.org/sdp",
                &"0.0.0-dev"
                    .parse()
                    .expect("static semantic version must parse"),
            )
            .expect("the product image resolves");
        image.product_version = product_version.to_string();
        image
    }

    const MINIMAL_APP: &str = indoc! {r#"
        ---
        apiVersion: spark.stackable.tech/v1alpha1
        kind: SparkApplication
        metadata:
          name: test
          namespace: default
        spec:
          mode: cluster
          mainApplicationFile: test.py
          sparkImage:
            productVersion: 1.2.3
    "#};

    fn test_openlineage_connection(
        credentials_secret_name: Option<String>,
    ) -> openlineage::ResolvedOpenLineageConnection {
        openlineage::v1alpha1::OpenLineageConnectionSpec {
            transport: openlineage::v1alpha1::OpenLineageTransport::Http(
                openlineage::v1alpha1::HttpTransport {
                    host: "marquez".parse().expect("valid host name"),
                    port: 5000,
                    path: openlineage::v1alpha1::HttpTransport::DEFAULT_PATH.to_string(),
                    tls: stackable_operator::commons::tls_verification::TlsClientDetails {
                        tls: None,
                    },
                    credentials_secret_name,
                },
            ),
        }
    }

    #[test]
    fn test_openlineage_full_transport_delivered_via_env_when_authenticated() {
        let spark_application =
            yaml_serde::from_str::<v1alpha1::SparkApplication>(MINIMAL_APP).unwrap();
        let connection = test_openlineage_connection(Some("ol-token".to_string()));

        let base_env = spark_application
            .env(&None, &None, Some(&connection))
            .unwrap();
        // Shared by all roles, so it must not carry the transport or the token reference.
        let shared: Vec<EnvVar> = base_env.clone().into();
        assert!(
            !shared.iter().any(|v| v.name == OPENLINEAGE_AUTH_API_KEY_ENV
                || v.name == OPENLINEAGE_TRANSPORT_URL_ENV),
            "OpenLineage transport env vars must not be in the env shared with executors"
        );

        let env: Vec<EnvVar> = spark_application
            .with_openlineage_transport_env(base_env, Some(&connection))
            .unwrap()
            .into();
        let value = |name| {
            env.iter()
                .find(|v| v.name == name)
                .and_then(|v| v.value.as_deref())
        };

        // The whole transport is delivered via env (not --conf) so OpenLineage keeps the auth.
        assert_eq!(value(OPENLINEAGE_TRANSPORT_TYPE_ENV), Some("http"));
        assert_eq!(
            value(OPENLINEAGE_TRANSPORT_URL_ENV),
            Some("http://marquez:5000")
        );
        assert_eq!(
            value(OPENLINEAGE_AUTH_TYPE_ENV),
            Some(OPENLINEAGE_AUTH_TYPE_API_KEY)
        );

        let key_var = env
            .iter()
            .find(|v| v.name == OPENLINEAGE_AUTH_API_KEY_ENV)
            .expect("auth api key env var present");
        assert!(
            key_var.value.is_none(),
            "the token must never be a literal env value"
        );
        let selector = key_var
            .value_from
            .as_ref()
            .and_then(|source| source.secret_key_ref.as_ref())
            .expect("api key sourced from a secretKeyRef");
        assert_eq!(selector.name, "ol-token");
        assert_eq!(selector.key, OPENLINEAGE_AUTH_SECRET_KEY);
    }

    #[test]
    fn test_no_openlineage_transport_env_vars_when_unauthenticated() {
        let spark_application =
            yaml_serde::from_str::<v1alpha1::SparkApplication>(MINIMAL_APP).unwrap();
        let connection = test_openlineage_connection(None);

        // A connection but no credentialsSecretName: transport stays in --conf, no OL env vars.
        let env: Vec<EnvVar> = spark_application
            .with_openlineage_transport_env(
                spark_application
                    .env(&None, &None, Some(&connection))
                    .unwrap(),
                Some(&connection),
            )
            .unwrap()
            .into();

        for name in [
            OPENLINEAGE_TRANSPORT_TYPE_ENV,
            OPENLINEAGE_TRANSPORT_URL_ENV,
            OPENLINEAGE_AUTH_TYPE_ENV,
            OPENLINEAGE_AUTH_API_KEY_ENV,
        ] {
            assert!(
                !env.iter().any(|v| v.name == name),
                "unexpected OpenLineage env var {name} when unauthenticated"
            );
        }
    }

    #[test]
    fn test_openlineage_authenticated_omits_transport_conf() {
        // With auth present the transport moves to env vars, so build_command must NOT emit the
        // `spark.openlineage.transport.*` --conf (that would make OpenLineage drop the env auth).
        // namespace / appName / listener stay in --conf (OPENLINEAGE_ENABLED_APP has the block).
        let spark_application: v1alpha1::SparkApplication =
            stackable_operator::utils::yaml_from_str_singleton_map(OPENLINEAGE_ENABLED_APP)
                .unwrap();
        let connection = test_openlineage_connection(Some("ol-token".to_string()));

        let command = spark_application
            .build_command(
                &None,
                &None,
                &test_product_image(&spark_application, "3.5.8"),
                Some(&connection),
                &ValidatedContainerdebugConfig::Disabled,
            )
            .unwrap()
            .join(" ");

        assert!(
            !command.contains("spark.openlineage.transport.type"),
            "transport.type must not be in --conf when authenticated"
        );
        assert!(
            !command.contains("spark.openlineage.transport.url"),
            "transport.url must not be in --conf when authenticated"
        );
        assert!(command.contains(r#"--conf "spark.openlineage.namespace="#));
        assert!(command.contains(r#"--conf "spark.openlineage.appName="#));
        assert!(command.contains(&format!(
            r#"--conf "spark.extraListeners={OPENLINEAGE_LISTENER_CLASS}""#
        )));
    }

    const OPENLINEAGE_ENABLED_APP: &str = indoc! {r#"
        ---
        apiVersion: spark.stackable.tech/v1alpha1
        kind: SparkApplication
        metadata:
          name: spark-examples
          namespace: default
        spec:
          mode: cluster
          mainApplicationFile: test.py
          sparkImage:
            productVersion: 1.2.3
          lineage:
            connection:
              inline:
                http:
                  host: marquez
                  port: 5000
    "#};

    #[test]
    fn test_openlineage_injects_conf_when_enabled() {
        let command = build_command_with_openlineage(OPENLINEAGE_ENABLED_APP, "4.1.2");

        assert!(command.contains(r#"--conf "spark.openlineage.transport.type=http""#));
        assert!(
            command.contains(r#"--conf "spark.openlineage.transport.url=http://marquez:5000""#)
        );
        // Namespace comes from the CRD, which defaults it to `default`.
        assert!(command.contains(r#"--conf "spark.openlineage.namespace=default""#));
        // The endpoint path comes from the connection, defaulting to /api/v1/lineage.
        assert!(
            command.contains(r#"--conf "spark.openlineage.transport.endpoint=/api/v1/lineage""#)
        );
        // appName falls back to metadata.name (no jobName / spark.app.name set).
        assert!(command.contains(r#"--conf "spark.openlineage.appName=spark-examples""#));
        assert!(command.contains(&format!(
            r#"--conf "spark.extraListeners={OPENLINEAGE_LISTENER_CLASS}""#
        )));
        // The jar is referenced via the stable, Scala/version-independent image symlink.
        assert!(command.contains(&format!(
            r#"--conf "spark.jars={OPENLINEAGE_JAR_LOCAL_URI}""#
        )));
        // --add-opens reaches both driver and executor.
        assert_eq!(
            command.matches(OPENLINEAGE_ADD_OPENS).count(),
            2,
            "expected --add-opens on both driver and executor extraJavaOptions"
        );
    }

    #[test]
    fn test_openlineage_stable_jar_uri_and_add_opens_on_spark_3() {
        // On the JDK 17 Spark 3.5.x images the operator references the same stable jar symlink (the
        // image points it at the Scala 2.12 build) and emits `--add-opens` as on Spark 4.x.
        let command = build_command_with_openlineage(OPENLINEAGE_ENABLED_APP, "3.5.8");

        assert!(command.contains(&format!(
            r#"--conf "spark.jars={OPENLINEAGE_JAR_LOCAL_URI}""#
        )));
        assert_eq!(command.matches(OPENLINEAGE_ADD_OPENS).count(), 2);
        // The rest of the OpenLineage wiring is still present on Spark 3.x.
        assert!(command.contains(&format!(
            r#"--conf "spark.extraListeners={OPENLINEAGE_LISTENER_CLASS}""#
        )));
        assert!(command.contains(r#"--conf "spark.openlineage.transport.type=http""#));
    }

    #[test]
    fn test_openlineage_injects_nothing_when_absent() {
        // No `lineage` block → OpenLineage is off (its absence is the disable switch).
        let yaml = indoc! {r#"
            ---
            apiVersion: spark.stackable.tech/v1alpha1
            kind: SparkApplication
            metadata:
              name: spark-examples
              namespace: default
            spec:
              mode: cluster
              mainApplicationFile: test.py
              sparkImage:
                productVersion: 1.2.3
        "#};
        let command = build_command_with_openlineage(yaml, "4.1.2");

        assert!(!command.contains("openlineage"));
        assert!(!command.contains("OpenLineageSparkListener"));
        assert!(!command.contains("--add-opens"));
        assert!(!command.contains("spark.jars="));
    }

    #[test]
    fn test_openlineage_appends_to_existing_extra_listeners() {
        let yaml = indoc! {r#"
            ---
            apiVersion: spark.stackable.tech/v1alpha1
            kind: SparkApplication
            metadata:
              name: spark-examples
              namespace: default
            spec:
              mode: cluster
              mainApplicationFile: test.py
              sparkImage:
                productVersion: 1.2.3
              lineage:
                connection:
                  inline:
                    http:
                      host: marquez
                      port: 5000
              sparkConf:
                spark.extraListeners: com.example.CustomListener
        "#};
        let command = build_command_with_openlineage(yaml, "4.1.2");

        assert!(command.contains(&format!(
            r#"--conf "spark.extraListeners=com.example.CustomListener,{OPENLINEAGE_LISTENER_CLASS}""#
        )));
    }

    #[test]
    fn test_openlineage_conf_is_overridable_via_spark_conf() {
        let yaml = indoc! {r#"
            ---
            apiVersion: spark.stackable.tech/v1alpha1
            kind: SparkApplication
            metadata:
              name: spark-examples
              namespace: default
            spec:
              mode: cluster
              mainApplicationFile: test.py
              sparkImage:
                productVersion: 1.2.3
              lineage:
                connection:
                  inline:
                    http:
                      host: marquez
                      port: 5000
              sparkConf:
                spark.openlineage.transport.url: http://custom:1234
                spark.openlineage.namespace: custom-ns
        "#};
        let command = build_command_with_openlineage(yaml, "4.1.2");

        assert!(command.contains(r#"--conf "spark.openlineage.transport.url=http://custom:1234""#));
        assert!(!command.contains("http://marquez:5000"));
        assert!(command.contains(r#"--conf "spark.openlineage.namespace=custom-ns""#));
    }

    #[test]
    fn test_openlineage_uses_https_when_tls_verification_set() {
        let yaml = indoc! {r#"
            ---
            apiVersion: spark.stackable.tech/v1alpha1
            kind: SparkApplication
            metadata:
              name: spark-examples
              namespace: default
            spec:
              mode: cluster
              mainApplicationFile: test.py
              sparkImage:
                productVersion: 1.2.3
              lineage:
                connection:
                  inline:
                    http:
                      host: marquez
                      port: 5000
                      tls:
                        verification:
                          server:
                            caCert:
                              secretClass: marquez-ca
        "#};
        let command = build_command_with_openlineage(yaml, "4.1.2");

        assert!(
            command.contains(r#"--conf "spark.openlineage.transport.url=https://marquez:5000""#)
        );
    }

    /// The OpenLineage connection's `caCert.secretClass` must be wired into the driver truststore,
    /// so the OpenLineage listener's HTTPS POST to the backend trusts the secret-operator cert.
    /// Without this the `https` scheme above is unusable (handshake fails against the default JVM
    /// truststore).
    #[test]
    fn test_openlineage_tls_secret_class_wired_into_truststore() {
        let yaml = indoc! {r#"
            ---
            apiVersion: spark.stackable.tech/v1alpha1
            kind: SparkApplication
            metadata:
              name: spark-examples
              namespace: default
            spec:
              mode: cluster
              mainApplicationFile: test.py
              sparkImage:
                productVersion: 1.2.3
              lineage:
                connection:
                  inline:
                    http:
                      host: marquez
                      port: 5000
                      tls:
                        verification:
                          server:
                            caCert:
                              secretClass: marquez-ca
        "#};
        let command = build_command_with_openlineage(yaml, "4.1.2");

        // The mounted secret-operator truststore for `marquez-ca` is imported into the shared
        // PKCS12 truststore.
        assert!(command.contains(&format!(
            "{STACKABLE_MOUNT_PATH_TLS}/marquez-ca/truststore.p12"
        )));
        // The driver + executor JVMs are pointed at that truststore.
        assert_eq!(
            command
                .matches(&format!(
                    "-Djavax.net.ssl.trustStore={STACKABLE_TRUST_STORE}/truststore.p12"
                ))
                .count(),
            2,
        );
    }

    /// Without an OpenLineage TLS `secretClass` (and no S3/logdir), no truststore is built and the
    /// driver JVM gets no truststore options.
    #[test]
    fn test_openlineage_without_tls_has_no_truststore() {
        let command = build_command_with_openlineage(OPENLINEAGE_ENABLED_APP, "4.1.2");

        assert!(!command.contains("-Djavax.net.ssl.trustStore="));
        assert!(!command.contains(STACKABLE_MOUNT_PATH_TLS));
    }

    #[rstest]
    #[case::spark_app_name(
        indoc! {r#"
            ---
            apiVersion: spark.stackable.tech/v1alpha1
            kind: SparkApplication
            metadata:
              name: metadata-name
              namespace: default
            spec:
              mode: cluster
              mainApplicationFile: test.py
              sparkImage:
                productVersion: 1.2.3
              lineage:
                connection:
                  inline:
                    http:
                      host: marquez
                      port: 5000
              sparkConf:
                spark.app.name: spark-conf-name
        "#},
        "spark-conf-name"
    )]
    #[case::lineage_app_name(
        indoc! {r#"
            ---
            apiVersion: spark.stackable.tech/v1alpha1
            kind: SparkApplication
            metadata:
              name: metadata-name
              namespace: default
            spec:
              mode: cluster
              mainApplicationFile: test.py
              sparkImage:
                productVersion: 1.2.3
              lineage:
                appName: lineage-name
                connection:
                  inline:
                    http:
                      host: marquez
                      port: 5000
              sparkConf:
                spark.app.name: spark-conf-name
        "#},
        "lineage-name"
    )]
    #[case::empty_lineage_app_name(
        indoc! {r#"
            ---
            apiVersion: spark.stackable.tech/v1alpha1
            kind: SparkApplication
            metadata:
              name: metadata-name
              namespace: default
            spec:
              mode: cluster
              mainApplicationFile: test.py
              sparkImage:
                productVersion: 1.2.3
              lineage:
                appName: ""
                connection:
                  inline:
                    http:
                      host: marquez
                      port: 5000
              sparkConf:
                spark.app.name: spark-conf-name
        "#},
        "spark-conf-name"
    )]
    #[case::metadata_name_fallback(
        indoc! {r#"
            ---
            apiVersion: spark.stackable.tech/v1alpha1
            kind: SparkApplication
            metadata:
              name: metadata-name
              namespace: default
            spec:
              mode: cluster
              mainApplicationFile: test.py
              sparkImage:
                productVersion: 1.2.3
              lineage:
                connection:
                  inline:
                    http:
                      host: marquez
                      port: 5000
        "#},
        "metadata-name"
    )]
    fn test_openlineage_app_name_resolution(#[case] yaml: &str, #[case] expected_name: &str) {
        let spark_application: v1alpha1::SparkApplication =
            stackable_operator::utils::yaml_from_str_singleton_map(yaml).unwrap();
        let resolved = spark_application.resolved_lineage_app_name().unwrap();

        assert_eq!(resolved, expected_name);
    }

    #[test]
    fn s3_credentials_are_not_traced() {
        let spark_application: v1alpha1::SparkApplication =
            stackable_operator::utils::yaml_from_str_singleton_map(indoc! {r#"
                apiVersion: spark.stackable.tech/v1alpha1
                kind: SparkApplication
                metadata:
                  name: spark-example
                  namespace: default
                spec:
                  mode: cluster
                  mainApplicationFile: test.py
                  sparkImage:
                    productVersion: 1.2.3
            "#})
            .expect("invalid test SparkApplication YAML");
        let resolved_product_image = spark_application
            .spec
            .spark_image
            .resolve(
                "spark-k8s",
                "oci.example.org/sdp",
                &"0.0.0-dev"
                    .parse()
                    .expect("static semantic version must parse"),
            )
            .expect("the product image resolves");
        let s3conn = Some(s3::v1alpha1::ConnectionSpec {
            host: "my-s3".to_string().try_into().expect("valid host"),
            port: None,
            access_style: Default::default(),
            credentials: Some(SecretClassVolume {
                secret_class: "s3-credentials".to_string(),
                scope: None,
            }),
            tls: TlsClientDetails { tls: None },
            region: Default::default(),
        });

        let script = spark_application
            .build_command(
                &s3conn,
                &None,
                &resolved_product_image,
                None,
                &ValidatedContainerdebugConfig::Disabled,
            )
            .expect("the submit command can be built")
            .join("\n");

        assert_not_traced(&script, "fs.s3a.secret.key=");
    }

    #[rstest]
    #[case::from_spark_image(None, "IfNotPresent")]
    #[case::spark_conf_wins(Some("Never"), "Never")]
    fn spark_image_pull_policy_is_passed_to_spark_submit(
        #[case] spark_conf_override: Option<&str>,
        #[case] expected: &str,
    ) {
        let spark_conf = spark_conf_override
            .map(|policy| {
                format!("\n  sparkConf:\n    spark.kubernetes.container.image.pullPolicy: {policy}")
            })
            .unwrap_or_default();
        let yaml = format!(
            indoc! {r#"
                apiVersion: spark.stackable.tech/v1alpha1
                kind: SparkApplication
                metadata:
                  name: spark-example
                  namespace: default
                spec:
                  mode: cluster
                  mainApplicationFile: test.py
                  sparkImage:
                    productVersion: 1.2.3
                    pullPolicy: IfNotPresent{spark_conf}
            "#},
            spark_conf = spark_conf
        );
        let spark_application: v1alpha1::SparkApplication =
            stackable_operator::utils::yaml_from_str_singleton_map(&yaml)
                .expect("invalid test SparkApplication YAML");

        let resolved_product_image = spark_application
            .spec
            .spark_image
            .resolve(
                "spark-k8s",
                "oci.example.org/sdp",
                &"0.0.0-dev"
                    .parse()
                    .expect("static semantic version must parse"),
            )
            .expect("the product image resolves");

        let command = spark_application
            .build_command(
                &None,
                &None,
                &resolved_product_image,
                None,
                &ValidatedContainerdebugConfig::Disabled,
            )
            .expect("the submit command can be built")
            .join(" ");

        let occurrences = command
            .matches("spark.kubernetes.container.image.pullPolicy=")
            .count();
        assert_eq!(
            1, occurrences,
            "the property must be passed exactly once, so that it is unambiguous"
        );
        assert!(
            command.contains(&format!(
                r#"--conf "spark.kubernetes.container.image.pullPolicy={expected}""#
            )),
            "expected pull policy {expected} in: {command}"
        );
    }

    #[test]
    fn authentication_is_on_by_default() {
        let command = build_command_with_openlineage(
            indoc! {r#"
                apiVersion: spark.stackable.tech/v1alpha1
                kind: SparkApplication
                metadata:
                  name: spark-example
                  namespace: default
                spec:
                  mode: cluster
                  mainApplicationFile: test.py
                  sparkImage:
                    productVersion: 1.2.3
            "#},
            "1.2.3",
        );

        assert!(
            command.contains(r#"--conf "spark.authenticate=true""#),
            "expected spark.authenticate=true in: {command}"
        );
    }

    #[test]
    fn spark_conf_can_turn_authentication_off() {
        let command = build_command_with_openlineage(
            indoc! {r#"
                apiVersion: spark.stackable.tech/v1alpha1
                kind: SparkApplication
                metadata:
                  name: spark-example
                  namespace: default
                spec:
                  mode: cluster
                  mainApplicationFile: test.py
                  sparkImage:
                    productVersion: 1.2.3
                  sparkConf:
                    spark.authenticate: "false"
            "#},
            "1.2.3",
        );

        assert_eq!(
            1,
            command.matches("spark.authenticate=").count(),
            "the property must be passed exactly once, so that it is unambiguous: {command}"
        );
        assert!(
            command.contains(r#"--conf "spark.authenticate=false""#),
            "expected spark.authenticate=false in: {command}"
        );
    }

    impl RoundtripTestData for v1alpha1::SparkApplicationSpec {
        fn roundtrip_test_data() -> Vec<Self> {
            stackable_operator::utils::yaml_from_str_singleton_map(indoc! {r#"
              - sparkImage:
                  productVersion: 3.5.8
                  pullPolicy: IfNotPresent
                image: my-registry.example.com/my-spark-deps:1.0.0
                mode: cluster
                mainClass: org.apache.spark.examples.SparkPi
                mainApplicationFile: /stackable/spark/examples/jars/spark-examples.jar
                vectorAggregatorConfigMapName: vector-aggregator-discovery
                args:
                  - "--verbose"
                  - "--input"
                  - "/data/in"
                sparkConf:
                  spark.kubernetes.file.upload.path: s3a://my-bucket
                s3connection:
                  reference: spark-data-s3-connection
                logFileDirectory:
                  s3:
                    prefix: eventlogs/
                    bucket:
                      reference: spark-history-s3-bucket
                env:
                  - name: TEST_SPARK_VAR_0
                    value: ORIGINAL
                  - name: TEST_SPARK_VAR_1
                    value: DONOTREPLACE
                job:
                  envOverrides:
                    TEST_SPARK_VAR_0: REPLACED
                  configOverrides:
                    security.properties:
                      test.job.securityProperties: test
                    spark-env.sh:
                      TEST_JOB_SPARK-ENV-SH: TEST
                  podOverrides:
                    spec:
                      serviceAccountName: override-sa
                      containers:
                        - name: spark-submit
                          resources:
                            requests:
                              cpu: 500m
                              memory: 512Mi
                            limits:
                              cpu: 1500m
                              memory: 1024Mi
                  jvmArgumentOverrides:
                    add:
                      - -Dhttps.proxyHost=proxy.my.corp
                      - -Dhttps.proxyPort=8080
                    remove:
                      - -Dunwanted=true
                    removeRegex:
                      - -Dnoisy=.*
                  config:
                    retryOnFailureCount: 2
                    requestedSecretLifetime: 7d
                    affinity:
                      nodeSelector:
                        disktype: ssd
                driver:
                  envOverrides:
                    TEST_SPARK_VAR_0: REPLACED
                  configOverrides:
                    security.properties:
                      test.driver.securityProperties: test
                    spark-env.sh:
                      TEST_DRIVER_SPARK-ENV-SH: TEST
                  podOverrides:
                    spec:
                      serviceAccountName: driver-sa
                  jvmArgumentOverrides:
                    add:
                      - -XX:+UseG1GC
                  config:
                    resources:
                      cpu:
                        min: 300m
                        max: 1200m
                      memory:
                        limit: 1024Mi
                    requestedSecretLifetime: 7d
                    affinity:
                      nodeSelector:
                        affinity-role: driver
                executor:
                  replicas: 1
                  envOverrides:
                    TEST_SPARK_VAR_0: REPLACED
                  configOverrides:
                    security.properties:
                      test.executor.securityProperties: test
                    spark-env.sh:
                      TEST_EXECUTOR_SPARK-ENV-SH: TEST
                  podOverrides:
                    spec:
                      serviceAccountName: executor-sa
                  jvmArgumentOverrides:
                    add:
                      - -XX:+UseG1GC
                  config:
                    resources:
                      cpu:
                        min: 1250m
                        max: 2000m
                      memory:
                        limit: 1024Mi
                    requestedSecretLifetime: 7d
                    affinity:
                      nodeSelector:
                        affinity-role: executor
                deps:
                  requirements:
                    - tabulate==0.8.9
                  packages:
                    - org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.1
                  repositories:
                    - https://repo.maven.apache.org/maven2/
                  excludePackages:
                    - org.slf4j:slf4j-log4j12
                volumes:
                  - name: script
                    configMap:
                      name: write-to-iceberg
                  - name: scratch
                    emptyDir: {}
              # Second entry covers the alternative enum variants:
              # - logFileDirectory.customLogDirectory (vs s3)
              # - s3connection.inline (vs reference)
              - sparkImage:
                  productVersion: 3.5.8
                mode: cluster
                mainApplicationFile: local:///stackable/app.jar
                s3connection:
                  inline:
                    host: test-minio
                    port: 9000
                    accessStyle: Path
                    credentials:
                      secretClass: s3-credentials-class
                logFileDirectory:
                  customLogDirectory: /mnt/spark-events
            "#})
            .expect("Failed to parse SparkApplicationSpec YAML")
        }
    }
}
