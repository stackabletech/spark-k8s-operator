# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]

### Added

- Add the `config.containerdebug` field to roles and role groups ([#815]).

### Changed

- Spark Connect security: reduce the permissions of the `spark-connect-clusterrole`.
  Remove access to Secrets and NetworkPolicies, which a Spark Connect server (client mode) does not use ([#823]).
- Bump `stackable-operator` to 0.124.0 ([#818]).
- All containers the operator creates now set `allowPrivilegeEscalation: false` and drop all
  capabilities, so product Pods meet the `restricted` Pod Security Standard ([#818]).
- Authentication between driver and executors (RPC and block transfer) is now on by default for
  `SparkApplication`s and `SparkConnectServer`s. A user's own `spark.authenticate` value still wins.
  Spark Connect servers restart during the operator upgrade and lose open client sessions ([#826]).

### Fixed

- Fresh `SparkConnectServer`s created with `clusterOperation.reconciliationPaused` set to `true` no
  longer put the operator into an endless reconciliation loop ([#818]).
- A `SparkApplication`, `SparkHistoryServer` or `SparkConnectServer` with a non-ASCII
  `spec.image.productVersion` or custom image tag no longer crashes the operator. Resolving the
  product image panicked when it truncated the version label at a byte inside a multi-byte
  character, which put the operator into `CrashLoopBackOff` and stopped the reconciliation of all
  Spark objects until the object was deleted. The object is now rejected with a reconciliation
  error ([#818]).

[#815]: https://github.com/stackabletech/spark-k8s-operator/pull/815
[#818]: https://github.com/stackabletech/spark-k8s-operator/pull/818
[#823]: https://github.com/stackabletech/spark-k8s-operator/pull/823
[#826]: https://github.com/stackabletech/spark-k8s-operator/pull/826

## [26.7.1] - 2026-12-16

### Fixed

- The submit Job and the history server no longer print S3 credentials to the container log ([#821]).
  Backport of [#796].

[#821]: https://github.com/stackabletech/spark-k8s-operator/pull/821

## [26.11.0] - 2026-11-20

## [26.11.0-rc1] - 2026-11-19

### Added

- Add support for emitting [OpenLineage](https://openlineage.io/) events from `SparkApplications` via `spec.lineage` ([#726]).
- Support for Spark `4.1.3` and `4.2.0` ([#790]).
- Support floating tags for product images via the new `spec.image.stackableVersionPolicy` field
  ([#773]).
- The history server and Spark Connect server StatefulSets now carry the
  `restarter.stackable.tech/enabled: "true"` label, opting them into the restarter-controller so
  that their Pods are automatically rolled when a mounted ConfigMap or Secret changes ([#754]).
- Add `/ready` endpoint to the operator Deployment, which reports the CRD installation status ([#779]).
- Add support for Spark 4.x and HBase connectors ([#797]).
- New `spec.cleanup` field controlling how long a finished driver Pod is kept, separately for a
  succeeded (`cleanup.afterSucceeded`, default `10m`) and a failed (`cleanup.afterFailed`, default
  `24h`) driver. `0s` deletes it right away. The resolved values are shown in `status.effectiveCleanup`
  ([#808]).
- The logs of the `containerdebug` process are now collected by the Vector agent and forwarded to
  the Vector aggregator ([#802]).

### Changed

- Bump `stackable-operator` to 0.121.0 ([#732], [#753], [#773], [#779], [#787]).
- Replace the unmaintained `serde_yaml` with `yaml_serde` ([#787]).
- All pods now set `securityContext.seccompProfile.type` to `RuntimeDefault` ([#787]).
- BREAKING: `spec.image.stackableVersion` must now be a full, valid semver version, e.g. `26.7.1`.
  Abbreviated values such as `26.7` are no longer accepted ([#773]).
- BREAKING: `spec.image.pullPolicy` now defaults to `IfNotPresent` for non-floating tags instead of
  always defaulting to `Always` ([#773]).
- Internal operator refactoring: introduce a build() step in the history and connect
  server reconcilers that assembles all relevant Kubernetes resources before anything
  is applied ([#721]).
- The RBAC ServiceAccounts and RoleBindings of the history and connect servers are now
  built with the operator-rs `v2::rbac` functions and carry the recommended labels ([#727]).
- All product containers now run with `securityContext.runAsNonRoot` set to `true` to improve security ([#744]).
- The reconcilers now apply resources in a discrete apply step; the connect server and application
  controllers additionally update the status in a discrete update_status step (the history server
  CRD has no status) ([#746]).
- BREAKING: Remove the `app.kubernetes.io/component` and `app.kubernetes.io/role-group` labels
  from the resources they don't apply to (previously set to `none` or a placeholder value such as
  `sparkapplication` or `default`). StatefulSets created by older operator versions cannot be
  updated in place: after the operator upgrade, delete each history server and Spark Connect
  StatefulSet so that the operator immediately recreates it with the new labels ([#753]).
- Environment variable overrides (`envOverrides`) are now applied after all environment variables
  set by the operator. In particular, `SPARK_CONF_DIR` of a SparkApplication can now be overridden,
  whereas previously the operator's values always took precedence ([#753]).
- BREAKING (behaviour): Keys of the `spark-env.sh` `configOverrides` must be valid shell
  identifiers (matching `[a-zA-Z_][a-zA-Z0-9_]*`) and are now rejected if they are not ([#761]).
- Make operations infallible where dependent on static inputs ([#766], [#769]).
- Bump stackable-operator to 0.119.0, 0.120.0 ([#779], [#726]).
- test: Bump vector-aggregator to 0.58.0 ([#784]).
- Support Vector 0.58.0 ([#784], [#788], [#789]).
- Deprecate support for Spark `4.1.2` ([#790]).
- ClusterRoles for Spark driver and Spark Connect now allow managing `networkpolicies`, which Spark 4.2 creates for executors by default ([#790]).
- The operator Deployment runs with a restricted security context and a read-only root filesystem, so it can be deployed into namespaces that enforce the `restricted` Pod Security Standard ([#795]).
- BREAKING (behaviour): Finished driver Pods are no longer deleted immediately but kept for
  `spec.cleanup.afterSucceeded` (default `10m`) or `spec.cleanup.afterFailed` (default `24h`). Set
  both to `0s` to delete them right away as before ([#808]).

### Removed

- Support for Spark `3.5.8` and `4.1.1` ([#790]).

### Fixed

- Fix a longstanding problem of including empty `categories`, `shortNames` and `additionalPrinterColumns` in the CRDs,
  which could cause problems with GitOps tools (e.g. ArgoCD) reporting a diff in the custom resources.
  See [our internal issue](https://github.com/stackabletech/hdfs-operator/issues/626) and [the fix](https://github.com/kube-rs/kube/pull/2042) for details ([#744]).
- BREAKING (behaviour): The `config` and `cliOverrides` of a SparkApplication role now take
  precedence over the ones of a referenced SparkApplicationTemplate. Previously the template
  value won and the value set on the SparkApplication was silently discarded ([#745]).
- BREAKING (behaviour): The `jvmArgumentOverrides` of a SparkApplication role are no longer
  discarded when the application references a SparkApplicationTemplate. The overrides of the
  template are now applied first and the ones of the SparkApplication on top of them, so an
  application can also remove a JVM argument that one of its templates added ([#745]).
- BREAKING: The connect and history-server listener PVC templates now carry the recommended
  labels without the version label, so that the labels stay stable across upgrades.
  Existing connect and history-server StatefulSets must be deleted once before the new operator
  can reconcile them (connect server: [#750], history server: [#753]).
- Previously the Spark Connect executors ran without `spark.executor.extraClassPath`,
  so the Connect jar and `/stackable/spark/extra-jars` were on the driver only and any query returning rows to a client failed to deserialize its tasks.
  Fixed by setting the property on the executor role to the same value as `spark.driver.extraClassPath` ([#755]).
- The history and connect controllers now watch all resources that they create, the missing RBAC
  `watch` permissions were added, and all controllers early-exit the reconcile action when the object
  is marked for deletion ([#757]).
- Re-added the ownerRef on driver pod to ensure GC cascade ([#758]).
- The `configOverrides` for `spark-env.sh` and `security.properties` of a SparkApplication now take
  effect in the submit, driver and executor Pods ([#761]).
- BREAKING (behaviour): The image pull policy is no longer ignored by several containers.
  `sparkImage.pullPolicy` of a SparkApplication now covers the driver and executor containers, the
  `job`, `requirements` and `tls` init containers and the user-supplied `spec.image`, and
  `image.pullPolicy` of a SparkConnectServer now covers its truststore init container and its
  executors. With the default `Always`, these containers pull on every start instead of using the
  node's image cache ([#764]).
- The submit Job and the history server no longer print S3 credentials to the container log ([#796]).
- The `containerdebug` process writes its log file again. The operator set
  `CONTAINERDEBUG_LOG_DIRECTORY`, which containerdebug stopped reading in its version 0.2.0 when it
  moved to `stackable-telemetry`; the directory is now set via `FILE_LOG_DIRECTORY`. The file is
  rotated hourly and at most two files are kept, because rotation is opt-in ([#802]).
- SparkApplication names can be up to 63 characters long again. SDP 26.7.0 restricted them
  to 40 characters, so applications with longer names failed validation ([#809]).

[#721]: https://github.com/stackabletech/spark-k8s-operator/pull/721
[#726]: https://github.com/stackabletech/spark-k8s-operator/pull/726
[#727]: https://github.com/stackabletech/spark-k8s-operator/pull/727
[#732]: https://github.com/stackabletech/spark-k8s-operator/pull/732
[#744]: https://github.com/stackabletech/spark-k8s-operator/pull/744
[#745]: https://github.com/stackabletech/spark-k8s-operator/pull/745
[#746]: https://github.com/stackabletech/spark-k8s-operator/pull/746
[#750]: https://github.com/stackabletech/spark-k8s-operator/pull/750
[#753]: https://github.com/stackabletech/spark-k8s-operator/pull/753
[#754]: https://github.com/stackabletech/spark-k8s-operator/pull/754
[#755]: https://github.com/stackabletech/spark-k8s-operator/pull/755
[#757]: https://github.com/stackabletech/spark-k8s-operator/pull/757
[#758]: https://github.com/stackabletech/spark-k8s-operator/pull/758
[#761]: https://github.com/stackabletech/spark-k8s-operator/pull/761
[#764]: https://github.com/stackabletech/spark-k8s-operator/pull/764
[#766]: https://github.com/stackabletech/spark-k8s-operator/pull/766
[#769]: https://github.com/stackabletech/spark-k8s-operator/pull/769
[#773]: https://github.com/stackabletech/spark-k8s-operator/pull/773
[#779]: https://github.com/stackabletech/spark-k8s-operator/pull/779
[#784]: https://github.com/stackabletech/spark-k8s-operator/pull/784
[#787]: https://github.com/stackabletech/spark-k8s-operator/pull/787
[#788]: https://github.com/stackabletech/spark-k8s-operator/pull/788
[#789]: https://github.com/stackabletech/spark-k8s-operator/pull/789
[#790]: https://github.com/stackabletech/spark-k8s-operator/pull/790
[#795]: https://github.com/stackabletech/spark-k8s-operator/pull/795
[#796]: https://github.com/stackabletech/spark-k8s-operator/pull/796
[#797]: https://github.com/stackabletech/spark-k8s-operator/pull/797
[#802]: https://github.com/stackabletech/spark-k8s-operator/pull/802
[#808]: https://github.com/stackabletech/spark-k8s-operator/pull/808
[#809]: https://github.com/stackabletech/spark-k8s-operator/pull/809

## [26.7.0] - 2026-07-21

## [26.7.0-rc1] - 2026-07-16

### Added

- BREAKING: Add required CLI argument and env var to set the image repository used to construct final product image names: `IMAGE_REPOSITORY` (`--image-repository`), eg. `oci.example.org/my/namespace` ([#684]).
- Support for Spark `4.1.2` ([#708])

### Fixed

- Application template merging should not ignore "*Overrides" fields ([#680]).
- SparkHistoryServer security.properties now contain the correct JVM DNS settings used across all Java products in the SDP platform ([#692]).
- Correctly propagate user arguments to the Spark Connect server ([#696]).

### Changed

- Bump stackable-operator to 0.113.3 ([#716]).
- Document Helm deployed RBAC permissions and remove unnecessary permissions ([#674]).
- Remove runtime usage of `product-config`. Default values that previously came from `deploy/config-spec/properties.yaml` are now defined in operator code and merged with CRD `configOverrides` ([#692]).
- BREAKING: Values previously configured via `properties.yaml` (the `product-config` mechanism) are no longer read at runtime. Users who relied on this file to set configuration defaults must migrate those settings to the `configOverrides` field in their custom resources ([#692]).
- BREAKING: Each custom resource accepts now only the known config files in `configOverrides`:
  - `SparkApplication`: `spark-env.sh` and `security.properties`
  - `SparkHistoryServer`: `spark-defaults.conf`, `spark-env.sh` and `security.properties`
  - `SparkConnectServer`: `spark-defaults.conf`, `metrics.properties` and `security.properties`
  Previously, arbitrary file names were silently accepted and ignored ([#679]).
- Bump `stackable-operator` to 0.110.1 ([#679]).
- Internal operator refactoring: introduce dereference() and validate() steps in the reconciler for spark application, spark connect and spark history server([#687]).
- test: Bump vector-aggregator to 0.55.0, replace /graphql call with gRPC call ([#689]).
- Fix the `SparkApplication` CRD description, which incorrectly described it as a "Spark cluster stacklet" rather than a Spark application ([#705]).
- BREAKING: make application templates namespaced instead of cluster wide objects ([#694]), reverted in [#719] and readded in [#720].

[#674]: https://github.com/stackabletech/spark-k8s-operator/pull/674
[#679]: https://github.com/stackabletech/spark-k8s-operator/pull/679
[#680]: https://github.com/stackabletech/spark-k8s-operator/pull/680
[#684]: https://github.com/stackabletech/spark-k8s-operator/pull/684
[#687]: https://github.com/stackabletech/spark-k8s-operator/pull/687
[#689]: https://github.com/stackabletech/spark-k8s-operator/pull/689
[#692]: https://github.com/stackabletech/spark-k8s-operator/pull/692
[#694]: https://github.com/stackabletech/spark-k8s-operator/pull/694
[#696]: https://github.com/stackabletech/spark-k8s-operator/pull/696
[#705]: https://github.com/stackabletech/spark-k8s-operator/pull/705
[#708]: https://github.com/stackabletech/spark-k8s-operator/pull/708
[#716]: https://github.com/stackabletech/spark-k8s-operator/pull/716
[#719]: https://github.com/stackabletech/spark-k8s-operator/pull/719
[#720]: https://github.com/stackabletech/spark-k8s-operator/pull/720

## [26.3.0] - 2026-03-16

## [26.3.0-rc1] - 2026-03-16

### Added

- Add conversion webhook ([#656]).
- Support objectOverrides using `.spec.objectOverrides` on the `SparkConnectServer` and `SparkHistoryServer`.
  See [objectOverrides concepts page](https://docs.stackable.tech/home/nightly/concepts/overrides/#object-overrides) for details ([#640]).
- Support for Spark `4.1.1` ([#642]).
- Add `SparkApplication.spec.job.retryOnFailureCount` field with a default of `0`.
  This has the effect that applications where the `spark-submit` Pod fails are not resubmitted.
  Previously, Jobs were retried at most 6 times by default ([#647]).
- Support for Spark `3.5.8` ([#650]).
- First class support for S3 on Spark connect clusters ([#652]).
- Spark applications can now have templates that are merged into the application manifest before reconciliation. This allows users with many applications to source out common configuration in a central place and reduce duplication ([#660]).

### Fixed

- Spark applications now correctly handle the case where both the History Server and the S3 connection use the same TLS secret class ([#655]).
  Previously, the Spark application pods contained the same TLS volume twice, which could not be applied to the API server.
- The spark-submit job now sets the correct `-Djavax.net.ssl.trustStore` properties ([#655]).
- Spark application jobs can now have pod/node affinities. This was an omission as the application driver and executors already had this field for a long time. ([#664]).
- Fix "404 page not found" error for the initial object list ([#666]).

### Changed

- Bump stackable-operator to 0.108.0, snafu to 0.9, strum to 0.28 ([#663], [#666]).
- Gracefully shutdown all concurrent tasks by forwarding the SIGTERM signal ([#651]).
- Remove the Spark application owner reference from the executor pods.
  This allows Kubernetes to garbage collect them early when the driver or the submit job fail ([#648]).
- Clean up driver pods when the spark application is finished.
  Previously, driver pods created by the submit job would be left hanging even after the job has been deleted ([#649]).

### Removed

- Support for Spark `3.5.7` and `4.0.1` ([#695])
- Support for Spark `3.5.6` ([#642]).
- Deprecated support for Spark `3.5.7` ([#650]).

[#640]: https://github.com/stackabletech/spark-k8s-operator/pull/640
[#642]: https://github.com/stackabletech/spark-k8s-operator/pull/642
[#647]: https://github.com/stackabletech/spark-k8s-operator/pull/647
[#648]: https://github.com/stackabletech/spark-k8s-operator/pull/648
[#649]: https://github.com/stackabletech/spark-k8s-operator/pull/649
[#650]: https://github.com/stackabletech/spark-k8s-operator/pull/650
[#651]: https://github.com/stackabletech/spark-k8s-operator/pull/651
[#652]: https://github.com/stackabletech/spark-k8s-operator/pull/652
[#655]: https://github.com/stackabletech/spark-k8s-operator/pull/655
[#656]: https://github.com/stackabletech/spark-k8s-operator/pull/656
[#660]: https://github.com/stackabletech/spark-k8s-operator/pull/660
[#663]: https://github.com/stackabletech/spark-k8s-operator/pull/663
[#664]: https://github.com/stackabletech/spark-k8s-operator/pull/664
[#666]: https://github.com/stackabletech/spark-k8s-operator/pull/666
[#695]: https://github.com/stackabletech/spark-k8s-operator/pull/695

## [25.11.0] - 2025-11-07

## [25.11.0-rc1] - 2025-11-06

### Added

- Add end-of-support checker which can be controlled with environment variables and CLI arguments ([#615]).
  - `EOS_CHECK_MODE` (`--eos-check-mode`) to set the EoS check mode. Currently, only "offline" is supported.
  - `EOS_INTERVAL` (`--eos-interval`) to set the interval in which the operator checks if it is EoS.
  - `EOS_DISABLED` (`--eos-disabled`) to disable the EoS checker completely.
- Add experimental support for Spark 4 ([#589])
- Helm: Allow Pod `priorityClassName` to be configured ([#608]).
- Support for Spark 3.5.7 ([#610]).
- Add metrics service with `prometheus.io/path|port|scheme` annotations for spark history server ([#619]).
- Add metrics service with `prometheus.io/path|port|scheme` annotations for spark connect ([#619]).

### Fixed

- SparkConnectServer: The `imagePullSecret` is now correctly passed to Spark executor pods ([#603]).
- Previously we had a bug that could lead to missing certificates ([#611]).

  This could be the case when you specified multiple CAs in your SecretClass.
  We now correctly handle multiple certificates in this cases.
  See [this GitHub issue](https://github.com/stackabletech/issues/issues/764) for details

- The service account of spark applications can now be overridden with pod overrides ([#617]).

  Previously the application service account was passed as command line argument to spark-submit
  and was thus not possible to overwrite with pod overrides for the driver and executors.
  This CLI argument has now been moved to the pod templates of the individual roles.

### Removed

- Support for Spark versions 3.5.5 has been dropped ([#610]).

### Changed

- Bump stackable-operator to `0.100.1` and product-config to `0.8.0` ([#622]).
- Bump testing-tools to `0.3.0-stackable0.0.0-dev` ([#638]).

[#589]: https://github.com/stackabletech/spark-k8s-operator/pull/589
[#603]: https://github.com/stackabletech/spark-k8s-operator/pull/603
[#608]: https://github.com/stackabletech/spark-k8s-operator/pull/608
[#610]: https://github.com/stackabletech/spark-k8s-operator/pull/610
[#611]: https://github.com/stackabletech/spark-k8s-operator/pull/611
[#615]: https://github.com/stackabletech/spark-k8s-operator/pull/615
[#617]: https://github.com/stackabletech/spark-k8s-operator/pull/617
[#619]: https://github.com/stackabletech/spark-k8s-operator/pull/619
[#622]: https://github.com/stackabletech/spark-k8s-operator/pull/622
[#638]: https://github.com/stackabletech/spark-k8s-operator/pull/638

## [25.7.0] - 2025-07-23

## [25.7.0-rc1] - 2025-07-18

### Added

- Experimental support for Spark Connect ([#539]).
- Adds new telemetry CLI arguments and environment variables ([#560]).
  - Use `--file-log-max-files` (or `FILE_LOG_MAX_FILES`) to limit the number of log files kept.
  - Use `--file-log-rotation-period` (or `FILE_LOG_ROTATION_PERIOD`) to configure the frequency of rotation.
  - Use `--console-log-format` (or `CONSOLE_LOG_FORMAT`) to set the format to `plain` (default) or `json`.
- Expose history and connect services via listener classes ([#562]).
- Support for Spark 3.5.6 ([#580]).
- Add RBAC rule to helm template for automatic cluster domain detection ([#592]).
- Add `sparkhistory` and `shs` shortnames for SparkHistoryServer ([#592]).

### Changed

- BREAKING: Replace stackable-operator `initialize_logging` with stackable-telemetry `Tracing` ([#547], [#554], [#560]).
  - The console log level was set by `SPARK_K8S_OPERATOR_LOG`, and is now set by `CONSOLE_LOG_LEVEL`.
  - The file log level was set by `SPARK_K8S_OPERATOR_LOG`, and is now set by `FILE_LOG_LEVEL`.
  - The file log directory was set by `SPARK_K8S_OPERATOR_LOG_DIRECTORY`, and is now set
    by `FILE_LOG_DIRECTORY` (or via `--file-log-directory <DIRECTORY>`).
  - Replace stackable-operator `print_startup_string` with `tracing::info!` with fields.
- BREAKING: Inject the vector aggregator address into the vector config using the env var `VECTOR_AGGREGATOR_ADDRESS` instead
  of having the operator write it to the vector config ([#551]).
- Document that Spark Connect doesn't integrate with the history server ([#559])
- test: Bump to Vector `0.46.1` ([#565]).
- Use versioned common structs ([#572]).
- BREAKING: Change the label `app.kubernetes.io/name` for Spark history and connect objects to use `spark-history` and `spark-connect` instead of `spark-k8s` ([#573]).
- BREAKING: The history Pods now have their own ClusterRole named `spark-history-clusterrole` ([#573]).
- BREAKING: Previously this operator would hardcode the UID and GID of the Pods being created to 1000/0, this has changed now ([#575])
  - The `runAsUser` and `runAsGroup` fields will not be set anymore by the operator
  - The defaults from the docker images itself will now apply, which will be different from 1000/0 going forward
  - This is marked as breaking because tools and policies might exist, which require these fields to be set
- Enable the built-in Prometheus servlet. The jmx exporter was removed in ([#584]) but added back in ([#585]).
- BREAKING: Bump stackable-operator to 0.94.0 and update other dependencies ([#592]).
  - The default Kubernetes cluster domain name is now fetched from the kubelet API unless explicitly configured.
  - This requires operators to have the RBAC permission to get nodes/proxy in the apiGroup "". The helm-chart takes care of this.
  - The CLI argument `--kubernetes-node-name` or env variable `KUBERNETES_NODE_NAME` needs to be set. The helm-chart takes care of this.

### Fixed

- Use `json` file extension for log files ([#553]).
- The Spark connect controller now watches StatefulSets instead of Deployments (again) ([#573]).
- BREAKING: Move `listenerClass` to `roleConfig` for Spark History Server and Spark Connect. Service names changed. ([#588]).
- Allow uppercase characters in domain names ([#592]).

### Removed

- Support for Spark versions 3.5.2 has been dropped ([#570]).
- Integration test spark-pi-public-s3 because the AWS SDK >2.24 doesn't support anonymous S3 access anymore ([#574]).
- Remove the `lastUpdateTime` field from the stacklet status ([#592]).
- Remove role binding to legacy service accounts ([#592]).

[#539]: https://github.com/stackabletech/spark-k8s-operator/pull/539
[#547]: https://github.com/stackabletech/spark-k8s-operator/pull/547
[#551]: https://github.com/stackabletech/spark-k8s-operator/pull/551
[#553]: https://github.com/stackabletech/spark-k8s-operator/pull/553
[#554]: https://github.com/stackabletech/spark-k8s-operator/pull/554
[#559]: https://github.com/stackabletech/spark-k8s-operator/pull/559
[#560]: https://github.com/stackabletech/spark-k8s-operator/pull/560
[#562]: https://github.com/stackabletech/spark-k8s-operator/pull/562
[#565]: https://github.com/stackabletech/spark-k8s-operator/pull/565
[#570]: https://github.com/stackabletech/spark-k8s-operator/pull/570
[#572]: https://github.com/stackabletech/spark-k8s-operator/pull/572
[#573]: https://github.com/stackabletech/spark-k8s-operator/pull/573
[#574]: https://github.com/stackabletech/spark-k8s-operator/pull/574
[#580]: https://github.com/stackabletech/spark-k8s-operator/pull/580
[#575]: https://github.com/stackabletech/spark-k8s-operator/pull/575
[#584]: https://github.com/stackabletech/spark-k8s-operator/pull/584
[#585]: https://github.com/stackabletech/spark-k8s-operator/pull/585
[#588]: https://github.com/stackabletech/spark-k8s-operator/pull/588
[#592]: https://github.com/stackabletech/spark-k8s-operator/pull/592

## [25.3.0] - 2025-03-21

### Added

- The lifetime of auto generated TLS certificates is now configurable with the role and roleGroup
  config property `requestedSecretLifetime`. This helps reducing frequent Pod restarts ([#501]).
- Run a `containerdebug` process in the background of each Spark container to collect debugging information ([#508]).
- Aggregate emitted Kubernetes events on the CustomResources ([#515]).
- Support configuring JVM arguments ([#532]).
- Support for S3 region ([#528]).

### Changed

- Default to OCI for image metadata and product image selection ([#514]).
- Update tests and docs to Spark version 3.5.5 ([#534])

[#501]: https://github.com/stackabletech/spark-k8s-operator/pull/501
[#508]: https://github.com/stackabletech/spark-k8s-operator/pull/508
[#514]: https://github.com/stackabletech/spark-k8s-operator/pull/514
[#515]: https://github.com/stackabletech/spark-k8s-operator/pull/515
[#528]: https://github.com/stackabletech/spark-k8s-operator/pull/528
[#532]: https://github.com/stackabletech/spark-k8s-operator/pull/532
[#534]: https://github.com/stackabletech/spark-k8s-operator/pull/534

## [24.11.1] - 2025-01-10

## [24.11.0] - 2024-11-18

### Added

- Make spark-env.sh configurable via `configOverrides` ([#473]).
- The Spark history server can now service logs from HDFS compatible systems ([#479]).
- The operator can now run on Kubernetes clusters using a non-default cluster domain.
  Use the env var `KUBERNETES_CLUSTER_DOMAIN` or the operator Helm chart property `kubernetesClusterDomain` to set a non-default cluster domain ([#480]).

### Changed

- Reduce CRD size from `1.2MB` to `103KB` by accepting arbitrary YAML input instead of the underlying schema for the following fields ([#450]):
  - `podOverrides`
  - `affinity`
  - `volumes`
  - `volumeMounts`
- Update tests and docs to Spark version 3.5.2 ([#459])

### Fixed

- BREAKING: The fields `connection` and `host` on `S3Connection` as well as `bucketName` on `S3Bucket`are now mandatory ([#472]).
- Fix `envOverrides` for SparkApplication and SparkHistoryServer ([#451]).
- Ensure SparkApplications can only create a single submit Job. Fix for #457 ([#460]).
- Invalid `SparkApplication`/`SparkHistoryServer` objects don't cause the operator to stop functioning (#[482]).

### Removed

- Support for Spark versions 3.4.2 and 3.4.3 has been dropped ([#459]).

[#450]: https://github.com/stackabletech/spark-k8s-operator/pull/450
[#451]: https://github.com/stackabletech/spark-k8s-operator/pull/451
[#459]: https://github.com/stackabletech/spark-k8s-operator/pull/459
[#460]: https://github.com/stackabletech/spark-k8s-operator/pull/460
[#472]: https://github.com/stackabletech/spark-k8s-operator/pull/472
[#473]: https://github.com/stackabletech/spark-k8s-operator/pull/473
[#479]: https://github.com/stackabletech/spark-k8s-operator/pull/479
[#480]: https://github.com/stackabletech/spark-k8s-operator/pull/480

## [24.7.0] - 2024-07-24

### Changed

- Bump `stackable-operator` to 0.70.0, `product-config` to 0.7.0, and other dependencies ([#401], [#425]).

### Fixed

- BREAKING (behaviour): Specified CPU resources are now applied correctly (instead of rounding it to the next whole number).
  This might affect your jobs, as they now e.g. only have 200m CPU resources requested instead of the 1000m it had so far,
  meaning they might slow down significantly ([#408]).
- Processing of corrupted log events fixed; If errors occur, the error
  messages are added to the log event ([#412]).

[#401]: https://github.com/stackabletech/spark-k8s-operator/pull/401
[#408]: https://github.com/stackabletech/spark-k8s-operator/pull/408
[#412]: https://github.com/stackabletech/spark-k8s-operator/pull/412
[#425]: https://github.com/stackabletech/spark-k8s-operator/pull/425

## [24.3.0] - 2024-03-20

### Added

- Helm: support labels in values.yaml ([#344]).
- Support version `3.5.1` ([#373]).
- Support version `3.4.2` ([#357]).
- `spec.job.config.volumeMounts` property to easily mount volumes on the job pod ([#359])

### Changed

- Various documentation of the CRD ([#319]).
- [BREAKING] Removed version field. Several attributes have been changed to mandatory. While this change is
  technically breaking, existing Spark jobs would not have worked before as these attributes were necessary ([#319]).
- [BREAKING] Remove `userClassPathFirst` properties from `spark-submit`. This is an experimental feature that was
  introduced to support logging in XML format. The side effect of this removal is that the vector agent cannot
  aggregate output from the `spark-submit` containers. On the other side, it enables dynamic provisionining of
  java packages (such as Delta Lake) with Stackable stock images which is much more important. ([#355])

### Fixed

- Add missing `deletecollection` RBAC permission for Spark drivers. Previously this caused confusing error
  messages in the spark driver log (`User "system:serviceaccount:default:my-spark-app" cannot deletecollection resource "configmaps" in API group "" in the namespace "default".`) ([#313]).

[#313]: https://github.com/stackabletech/spark-k8s-operator/pull/313
[#319]: https://github.com/stackabletech/spark-k8s-operator/pull/319
[#344]: https://github.com/stackabletech/spark-k8s-operator/pull/344
[#355]: https://github.com/stackabletech/spark-k8s-operator/pull/355
[#357]: https://github.com/stackabletech/spark-k8s-operator/pull/357
[#359]: https://github.com/stackabletech/spark-k8s-operator/pull/359
[#373]: https://github.com/stackabletech/spark-k8s-operator/pull/373

## [23.11.0] - 2023-11-24

### Added

- Default stackableVersion to operator version. It is recommended to remove `spec.image.stackableVersion` from your custom resources ([#267], [#268]).
- Configuration overrides for the JVM security properties, such as DNS caching ([#272]).
- Support PodDisruptionBudgets for HistoryServer ([#288]).
- Support for versions 3.4.1, 3.5.0 ([#291]).
- History server now exports metrics via jmx exporter (port 18081) ([#291]).
- Document graceful shutdown ([#306]).

### Changed

- `vector` `0.26.0` -> `0.33.0` ([#269], [#291]).
- `operator-rs` `0.44.0` -> `0.55.0` ([#267], [#275], [#288], [#291]).
- Removed usages of SPARK_DAEMON_JAVA_OPTS since it's not a reliable way to pass extra JVM options ([#272]).
- [BREAKING] use product image selection instead of version ([#275]).
- [BREAKING] refactored application roles to use `CommonConfiguration` structures from the operator framework ([#277]).
- Let secret-operator handle certificate conversion ([#286]).
- Extended resource-usage documentation ([#297]).

### Fixed

- Dynamic loading of Maven packages ([#281]).
- Re-instated driver/executor cores setting ([#302]).

### Removed

- Removed support for versions 3.2.1, 3.3.0 ([#291]).

[#267]: https://github.com/stackabletech/spark-k8s-operator/pull/267
[#268]: https://github.com/stackabletech/spark-k8s-operator/pull/268
[#269]: https://github.com/stackabletech/spark-k8s-operator/pull/269
[#272]: https://github.com/stackabletech/spark-k8s-operator/pull/272
[#275]: https://github.com/stackabletech/spark-k8s-operator/pull/275
[#277]: https://github.com/stackabletech/spark-k8s-operator/pull/277
[#281]: https://github.com/stackabletech/spark-k8s-operator/pull/281
[#286]: https://github.com/stackabletech/spark-k8s-operator/pull/286
[#288]: https://github.com/stackabletech/spark-k8s-operator/pull/288
[#291]: https://github.com/stackabletech/spark-k8s-operator/pull/291
[#297]: https://github.com/stackabletech/spark-k8s-operator/pull/297
[#302]: https://github.com/stackabletech/spark-k8s-operator/pull/302
[#306]: https://github.com/stackabletech/spark-k8s-operator/pull/306

## [23.7.0] - 2023-07-14

### Added

- Generate OLM bundle for Release 23.4.0 ([#238]).
- Add support for Spark 3.4.0 ([#243]).
- Add support for using custom certificates when accessing S3 with TLS ([#247]).
- Use bitnami charts for testing S3 access with TLS ([#247]).
- Set explicit resources on all containers ([#249]).
- Support pod overrides ([#256]).

### Changed

- `operator-rs` `0.38.0` -> `0.44.0` ([#235], [#259]).
- Use 0.0.0-dev product images for testing ([#236]).
- Use testing-tools 0.2.0 ([#236]).
- Run as root group ([#241]).
- Added kuttl test suites ([#252]).

### Fixed

- Fix quoting issues when spark config values contain spaces ([#243]).
- Increase the size limit of log volumes ([#259]).
- Typo in executor cpu limit property ([#263]).

[#235]: https://github.com/stackabletech/spark-k8s-operator/pull/235
[#236]: https://github.com/stackabletech/spark-k8s-operator/pull/236
[#238]: https://github.com/stackabletech/spark-k8s-operator/pull/238
[#241]: https://github.com/stackabletech/spark-k8s-operator/pull/241
[#243]: https://github.com/stackabletech/spark-k8s-operator/pull/243
[#247]: https://github.com/stackabletech/spark-k8s-operator/pull/247
[#252]: https://github.com/stackabletech/spark-k8s-operator/pull/252
[#249]: https://github.com/stackabletech/spark-k8s-operator/pull/249
[#256]: https://github.com/stackabletech/spark-k8s-operator/pull/256
[#259]: https://github.com/stackabletech/spark-k8s-operator/pull/259
[#263]: https://github.com/stackabletech/spark-k8s-operator/pull/263

## [23.4.0] - 2023-04-17

### Added

- Deploy default and support custom affinities ([#217])
- Log aggregation added ([#226]).

### Changed

- [BREAKING] Support specifying Service type for HistoryServer.
  This enables us to later switch non-breaking to using `ListenerClasses` for the exposure of Services.
  This change is breaking, because - for security reasons - we default to the `cluster-internal` `ListenerClass`.
  If you need your cluster to be accessible from outside of Kubernetes you need to set `clusterConfig.listenerClass`
  to `external-unstable` or `external-stable` ([#228]).
- [BREAKING]: Dropped support for old `spec.{driver,executor}.nodeSelector` field. Use `spec.{driver,executor}.affinity.nodeSelector` instead ([#217])
- Revert openshift settings ([#207])
- BUGFIX: assign service account to history pods ([#207])
- Merging and validation of the configuration refactored ([#223])
- `operator-rs` `0.36.0` → `0.38.0` ([#223])

[#207]: https://github.com/stackabletech/spark-k8s-operator/pull/207
[#217]: https://github.com/stackabletech/spark-k8s-operator/pull/217
[#223]: https://github.com/stackabletech/spark-k8s-operator/pull/223
[#226]: https://github.com/stackabletech/spark-k8s-operator/pull/226
[#228]: https://github.com/stackabletech/spark-k8s-operator/pull/228

## [23.1.0] - 2023-01-23

### Added

- Create and manage history servers ([#187])

[#187]: https://github.com/stackabletech/spark-k8s-operator/pull/187

### Changed

- Updated stackable image versions ([#176])
- `operator-rs` `0.22.0` → `0.27.1` ([#178])
- `operator-rs` `0.27.1` -> `0.30.2` ([#187])
- Don't run init container as root and avoid chmod and chowning ([#183])
- [BREAKING] Implement fix for S3 reference inconsistency as described in the issue #162 ([#187])

[#176]: https://github.com/stackabletech/spark-k8s-operator/pull/176
[#178]: https://github.com/stackabletech/spark-k8s-operator/pull/178
[#183]: https://github.com/stackabletech/spark-k8s-operator/pull/183

## [0.6.0] - 2022-11-07

### Changed

- Bumped image to `3.3.0-stackable0.2.0` in tests and docs ([#145])
- BREAKING: use resource limit struct instead of passing spark configuration arguments ([#147])
- Fixed resources test ([#151])
- Fixed inconsistencies with resources usage ([#166])

[#145]: https://github.com/stackabletech/spark-k8s-operator/pull/145
[#147]: https://github.com/stackabletech/spark-k8s-operator/pull/147
[#151]: https://github.com/stackabletech/spark-k8s-operator/pull/151
[#166]: https://github.com/stackabletech/spark-k8s-operator/pull/166

## [0.5.0] - 2022-09-06

### Added

- Add Getting Started documentation ([#114]).

[#114]: https://github.com/stackabletech/spark-k8s-operator/pull/114

### Fixed

- Add missing role to read S3Connection and S3Bucket objects ([#112]).
- Update annotation due to update to rust version ([#114]).
- Update RBAC properties for OpenShift compatibility ([#126]).

[#112]: https://github.com/stackabletech/spark-k8s-operator/pull/112
[#126]: https://github.com/stackabletech/spark-k8s-operator/pull/126

## [0.4.0] - 2022-08-03

### Changed

- Include chart name when installing with a custom release name ([#97])
- Pinned MinIO version for tests ([#100])
- `operator-rs` `0.21.0` → `0.22.0` ([#102]).
- Added owner-reference to pod templates ([#104])
- Added kuttl test for the case when pyspark jobs are provisioned using the `image` property of the `SparkApplication` definition ([#107])

[#97]: https://github.com/stackabletech/spark-k8s-operator/pull/92
[#100]: https://github.com/stackabletech/spark-k8s-operator/pull/100
[#102]: https://github.com/stackabletech/spark-k8s-operator/pull/102
[#104]: https://github.com/stackabletech/spark-k8s-operator/pull/104
[#107]: https://github.com/stackabletech/spark-k8s-operator/pull/107

## [0.3.0] - 2022-06-30

### Added

### Changed

- BREAKING: Use current S3 connection/bucket structs ([#86])
- Add node selector to top-level job and specify node selection in PVC-relevant tests ([#90])
- Update kuttl tests to use Spark 3.3.0 ([#91])
- Bugfix for duplicate volume mounts in PySpark jobs ([#92])

[#86]: https://github.com/stackabletech/spark-k8s-operator/pull/86
[#90]: https://github.com/stackabletech/spark-k8s-operator/pull/90
[#91]: https://github.com/stackabletech/spark-k8s-operator/pull/91
[#92]: https://github.com/stackabletech/spark-k8s-operator/pull/92

## [0.2.0] - 2022-06-21

### Added

- Added new fields to govern image pull policy ([#75])
- New `nodeSelector` fields for both the driver and the executors ([#76])
- Mirror driver pod status to the corresponding spark application ([#77])

[#75]: https://github.com/stackabletech/spark-k8s-operator/pull/75
[#76]: https://github.com/stackabletech/spark-k8s-operator/pull/76
[#77]: https://github.com/stackabletech/spark-k8s-operator/pull/77

### Changed

- Updated examples ([#71])

[#71]: https://github.com/stackabletech/spark-k8s-operator/pull/71

## [0.1.0] - 2022-05-05

### Added

- Initial commit
- ServiceAccount, ClusterRole and RoleBinding for Spark driver ([#39])
- S3 credentials can be provided via a Secret ([#42])
- Job information can be passed via a configuration map ([#50])
- Update S3 bucket specification to be conform with the corresponding ADR ([#55])

[#39]: https://github.com/stackabletech/spark-k8s-operator/pull/39
[#42]: https://github.com/stackabletech/spark-k8s-operator/pull/42
[#50]: https://github.com/stackabletech/spark-k8s-operator/pull/50
[#55]: https://github.com/stackabletech/spark-k8s-operator/pull/55
