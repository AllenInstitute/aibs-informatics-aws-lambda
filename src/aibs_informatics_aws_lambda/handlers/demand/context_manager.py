"""Demand execution context management.

Provides context managers and utilities for setting up and managing
demand execution environments including EFS volumes, batch jobs,
and data synchronization.
"""

import logging
import re
import sys
import uuid
from copy import deepcopy
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

from aibs_informatics_aws_utils.batch import (
    BatchJobBuilder,
    to_mount_point,
    to_resource_requirements,
    to_volume,
)
from aibs_informatics_aws_utils.constants.efs import (
    EFS_SCRATCH_ACCESS_POINT_NAME,
    EFS_SCRATCH_PATH,
    EFS_SHARED_ACCESS_POINT_NAME,
    EFS_SHARED_PATH,
)
from aibs_informatics_aws_utils.efs import (
    MountPointConfiguration,
    get_efs_access_point,
    get_efs_file_system,
    get_local_path,
)
from aibs_informatics_aws_utils.efs.paths import get_efs_path
from aibs_informatics_core.env import EnvBase
from aibs_informatics_core.models.aws.efs import EFSPath
from aibs_informatics_core.models.aws.s3 import S3Path
from aibs_informatics_core.models.data_sync import PrepareBatchDataSyncRequest
from aibs_informatics_core.models.demand_execution import DemandExecution
from aibs_informatics_core.models.demand_execution.resolvables import Resolvable, Uploadable
from aibs_informatics_core.utils.hashing import sha256_hexdigest
from aibs_informatics_core.utils.os_operations import write_env_file
from aibs_informatics_core.utils.units import BYTES_PER_GIBIBYTE

from aibs_informatics_aws_lambda.handlers.data_sync.model import RemoveDataPathsRequest
from aibs_informatics_aws_lambda.handlers.demand.model import (
    ContextManagerConfiguration,
    EnvFileWriteMode,
)
from aibs_informatics_aws_lambda.handlers.demand.naming import (
    build_efs_volume_name,
    check_ecs_volume_component_budget,
)

if TYPE_CHECKING:  # pragma: no cover
    from mypy_boto3_batch.type_defs import (
        EFSVolumeConfigurationTypeDef,
        MountPointTypeDef,
        VolumeTypeDef,
    )
else:
    MountPointTypeDef = dict
    VolumeTypeDef = dict
    EFSVolumeConfigurationTypeDef = dict


logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

# Length of the per-execution TMPDIR name (isolate_tmp_dir). Under a 35-char scratch mount,
# <scratch>/tmp/<full uuid> is 76 chars and multiprocessing's socket path in it
# ($TMPDIR/pymp-XXXXXXXX/listener-XXXXXXXX) is 108, over Linux's 107-char AF_UNIX limit; 12 chars
# gives 52 / 84. 12 hex chars keep 48 random bits, so name collisions are negligible.
ISOLATED_TMP_DIR_NAME_LENGTH = 12


def get_isolated_tmp_dir_name(execution_id: str) -> str:
    """Returns the short, per-execution tmp directory name used when isolating TMPDIR

    The name is the first 12 hex characters of the execution id if it is a UUID, otherwise
    of the SHA-256 digest of the execution id. It is never empty.

    Example:
        0c1cd261-f337-459b-8194-3fa57b5ebd4a -> 0c1cd261f337

    Args:
        execution_id (str): The demand execution id.

    Returns:
        tmp directory name for the execution
    """
    try:
        return uuid.UUID(execution_id).hex[:ISOLATED_TMP_DIR_NAME_LENGTH]
    except ValueError:
        return sha256_hexdigest(execution_id)[:ISOLATED_TMP_DIR_NAME_LENGTH]


@dataclass
class BatchEFSConfiguration:
    """Configuration for mounting an EFS volume in AWS Batch.

    Encapsulates the mount point configuration and generates the
    necessary AWS Batch volume and mount point type definitions.

    Attributes:
        mount_point_config: The underlying mount point configuration.
        read_only: Whether the mount should be read-only.
        mount_point: Generated AWS Batch mount point type definition.
        volume: Generated AWS Batch volume type definition.

    Example:
        ```python
        config = BatchEFSConfiguration.build(
            access_point="fsap-12345",
            mount_path="/opt/efs/scratch",
            read_only=False
        )
        ```
    """

    mount_point_config: MountPointConfiguration
    read_only: bool = False
    mount_point: MountPointTypeDef = field(init=False)
    volume: VolumeTypeDef = field(init=False)

    def __post_init__(self) -> None:
        file_system = self.mount_point_config.file_system
        access_point = self.mount_point_config.access_point
        # volume_name must fit a 256 byte openssl buffer downstream in efs-utils;
        # see handlers.demand.naming.
        volume_name = build_efs_volume_name(
            mount_path=self.mount_path,
            file_system_id=file_system["FileSystemId"],
            access_point_id=access_point["AccessPointId"] if access_point else None,
        )

        efs_volume_configuration: EFSVolumeConfigurationTypeDef = {
            "fileSystemId": self.mount_point_config.file_system["FileSystemId"],
            "rootDirectory": "/",
        }
        if self.mount_point_config.access_point:
            efs_volume_configuration["transitEncryption"] = "ENABLED"
            efs_volume_configuration["authorizationConfig"] = {
                "accessPointId": self.mount_point_config.access_point["AccessPointId"],  # type: ignore
                "iam": "DISABLED",
            }
        self.mount_point = to_mount_point(
            self.mount_point_config.mount_point.as_posix(), self.read_only, volume_name
        )
        self.volume = to_volume(None, volume_name, efs_volume_configuration)

    @property
    def mount_path(self) -> Path:
        """Get the mount path for this configuration.

        Returns:
            The container path where this volume is mounted.
        """
        return self.mount_point_config.mount_point

    @classmethod
    def build(cls, access_point: str, mount_path: Path | str, read_only: bool = False):
        """Build a BatchEFSConfiguration from an access point.

        Args:
            access_point (str): The EFS access point ID.
            mount_path (Union[Path, str]): Path where the volume will be mounted.
            read_only (bool): Whether the mount should be read-only.

        Returns:
            Configured BatchEFSConfiguration instance.
        """
        mount_point_config = MountPointConfiguration.build(
            mount_point=mount_path,
            access_point=access_point,
        )
        return BatchEFSConfiguration(mount_point_config=mount_point_config, read_only=read_only)


@dataclass
class DemandExecutionContextManager:
    """Manages the context and configuration for demand executions.

    Coordinates EFS volume configurations, data synchronization requests,
    and AWS Batch job building for demand executions.

    This class handles:
    - Path resolution between container and EFS paths
    - Pre-execution data sync setup (inputs)
    - Post-execution data sync setup (outputs)
    - Batch job builder configuration
    - Working directory and cleanup management

    Attributes:
        demand_execution: The demand execution to manage.
        scratch_vol_configuration: EFS configuration for scratch storage.
        shared_vol_configuration: EFS configuration for shared/input storage.
        tmp_vol_configuration: Optional EFS configuration for temp storage.
        configuration: Context manager configuration options.
        env_base: Environment base for resource naming.

    Example:
        ```python
        context_manager = DemandExecutionContextManager.from_demand_execution(
            demand_execution=execution,
            env_base=env_base,
        )
        batch_builder = context_manager.batch_job_builder
        ```
    """

    demand_execution: DemandExecution
    scratch_vol_configuration: BatchEFSConfiguration
    shared_vol_configuration: BatchEFSConfiguration
    tmp_vol_configuration: BatchEFSConfiguration | None = None
    configuration: ContextManagerConfiguration = field(default_factory=ContextManagerConfiguration)
    env_base: EnvBase = field(default_factory=EnvBase.from_env)

    def __post_init__(self):
        """Initialize the context manager.

        Sets up the batch job builder and updates demand execution
        parameter inputs and outputs with resolved paths.
        """
        self._batch_job_builder = None
        logging.info(f"Creating DemandExecutionContextManager {self}")
        self.demand_execution = update_demand_execution_parameter_inputs(
            demand_execution=self.demand_execution,
            container_shared_path=self.container_shared_path,
            container_working_path=self.container_working_path,
            isolate_inputs=self.configuration.isolate_inputs,
        )
        self.demand_execution = update_demand_execution_parameter_outputs(
            self.demand_execution, self.container_working_path
        )

    @property
    def container_working_path(self) -> Path:
        """Returns the container path for the working data path for the demand execution

        Example:
            /opt/efs/scratch/{EXECUTION_ID}


        Returns:
            container path for working data path directory
        """
        return self.scratch_vol_configuration.mount_point_config.as_mounted_path(
            self.demand_execution.execution_id
        )

    @property
    def container_tmp_path(self) -> Path:
        """Returns the container path for the tmp directory (TMPDIR)

        The tmp root is the tmp volume's mount point if one is configured, otherwise
        ``{scratch mount}/tmp``. By default the tmp root itself is used and is shared by all
        executions. If ``configuration.isolate_tmp_dir`` is set, a per-execution subdirectory
        of the tmp root is used instead (see `get_isolated_tmp_dir_name`).

        Example:
            /opt/efs/scratch/tmp                    (shared, no tmp volume)
            /opt/efs/tmp                            (shared, tmp volume)
            /opt/efs/scratch/tmp/0c1cd261f337       (isolated, no tmp volume)
            /opt/efs/tmp/0c1cd261f337               (isolated, tmp volume)

        Returns:
            container path for tmp directory
        """
        if self.tmp_vol_configuration:
            tmp_root = self.tmp_vol_configuration.mount_point_config.mount_point
        else:
            tmp_root = self.scratch_vol_configuration.mount_point_config.as_mounted_path("tmp")
        if self.configuration.isolate_tmp_dir:
            return tmp_root / get_isolated_tmp_dir_name(self.demand_execution.execution_id)
        return tmp_root

    @property
    def container_shared_path(self) -> Path:
        """Returns the container path for the shared volume

        Example:
            /opt/efs/shared

        Returns:
            container path for shared volume
        """
        return self.shared_vol_configuration.mount_point_config.mount_point

    @property
    def efs_working_path(self) -> EFSPath:
        """Returns the global EFS path for working data path for the demand execution

        Example:
            efs://fs-12345678:/scratch/{EXECUTION_ID}

        Returns:
            EFS URI for working data path directory
        """
        return get_efs_path(self.container_working_path, mount_points=self.efs_mount_points)

    @property
    def efs_tmp_path(self) -> EFSPath:
        """Returns the global EFS path for tmp data path (see `container_tmp_path`)

        Example:
            efs://fs-12345678:/scratch/tmp

        Returns:
            EFS URI for tmp data path directory
        """
        return get_efs_path(self.container_tmp_path, mount_points=self.efs_mount_points)

    @property
    def efs_shared_path(self) -> EFSPath:
        """Returns the global EFS path for shared (inputs) data path

        Example:
            efs://fs-12345678:/shared

        Returns:
            EFS URI for shared data path directory
        """
        return get_efs_path(self.container_shared_path, mount_points=self.efs_mount_points)

    @property
    def efs_mount_points(self) -> list[MountPointConfiguration]:
        """Returns a list of mount points for the EFS volumes used by the aws batch job

        Returns:
            list of mount point configurations
        """
        mpcs = [
            self.scratch_vol_configuration.mount_point_config,
            self.shared_vol_configuration.mount_point_config,
        ]
        if self.tmp_vol_configuration:
            mpcs.append(self.tmp_vol_configuration.mount_point_config)
        return mpcs

    @property
    def batch_job_builder(self) -> BatchJobBuilder:
        """Get or create the batch job builder for this execution.

        Lazily creates the BatchJobBuilder on first access with
        all necessary configurations.

        Returns:
            Configured BatchJobBuilder instance.
        """
        if not self._batch_job_builder:
            self._batch_job_builder = generate_batch_job_builder(
                demand_execution=self.demand_execution,
                working_path=self.efs_working_path,
                tmp_path=self.efs_tmp_path,
                scratch_mount_point=self.scratch_vol_configuration.mount_point_config,
                shared_mount_point=self.shared_vol_configuration.mount_point_config,
                tmp_mount_point=self.tmp_vol_configuration.mount_point_config
                if self.tmp_vol_configuration
                else None,
                env_base=self.env_base,
                env_file_write_mode=self.configuration.env_file_write_mode,
            )
        return self._batch_job_builder

    @property
    def batch_job_queue_name(self) -> str:
        """Get the batch job queue name for this execution.

        Returns:
            The AWS Batch job queue name.
        """
        return get_batch_job_queue_name(self.demand_execution)

    @property
    def pre_execution_data_sync_requests(self) -> list[PrepareBatchDataSyncRequest]:
        """Generate data sync requests for pre-execution input staging.

        Creates requests to sync input data from S3 to EFS before
        the batch job runs. Per-param include/exclude filters are carried through, bounding
        what this execution transfers.

        Note:
            Filters bound what is *transferred*, not what is present at the destination. On the
            shared (non-isolated) input path the destination is keyed on
            ``sha256(remote_value)`` alone -- see
            :func:`update_demand_execution_parameter_inputs` -- so the key does not vary with
            the filters. Two executions filtering the same remote differently therefore share a
            directory, and since these syncs never delete (see ``delete`` below) a filtered
            execution can find a superset already staged by an earlier one. Incorporating the
            filters into that key is a known deferred gap (OCSDV-452); exposure is limited
            because ``ContextManagerConfiguration.isolate_inputs`` defaults to True.

        Returns:
            List of data sync requests for input data.
        """
        requests = []
        temporary_request_payload_root = (
            self.configuration.input_data_sync_configuration.temporary_request_payload_path
        )
        for i, param in enumerate(
            self.demand_execution.execution_parameters.downloadable_job_param_inputs
        ):
            temporary_request_payload_path = None
            if temporary_request_payload_root:
                temporary_request_payload_path = temporary_request_payload_root / f"input_{i}/"
            requests.append(
                PrepareBatchDataSyncRequest(
                    source_path=S3Path(param.remote_value),
                    destination_path=get_efs_path(
                        local_path=Path(param.value),
                        raise_if_unresolved=True,
                        mount_points=self.efs_mount_points,
                    ),
                    retain_source_data=True,
                    require_lock=True,
                    batch_size_bytes_limit=75 * BYTES_PER_GIBIBYTE,  # 75 GiB max
                    temporary_request_payload_path=temporary_request_payload_path,
                    size_only=self.configuration.input_data_sync_configuration.size_only,
                    force=self.configuration.input_data_sync_configuration.force,
                    filter_config=param.filter_config,
                    # Input destinations are shared and cached across executions (see
                    # update_demand_execution_parameter_inputs). `delete` is the caller's gate on
                    # the destructive interaction between filters and mirroring: with delete=True
                    # a filtered sync treats everything the filters exclude as unexpected at the
                    # destination and removes it, which would evict another execution's cached
                    # copy of the same input. We only ever add to that destination.
                    delete=False,
                )
            )
        logger.info(
            f"Generated {len(requests)} data sync requests for pre-execution data sync: {requests}"
        )
        return requests

    @property
    def post_execution_data_sync_requests(self) -> list[PrepareBatchDataSyncRequest]:
        """Generate data sync requests for post-execution output upload.

        Creates requests to sync output data from EFS to S3 after
        the batch job completes. Per-param include/exclude filters are carried through so that
        only the requested subset of each output is uploaded.

        Warning:
            On outputs, filtering means "do not upload", NOT "keep locally". These requests set
            retain_source_data=False, so sync_local_to_s3 ends by calling remove_path on the
            source, and cleanup_working_dir defaults to True, which removes the whole working
            directory afterwards. Excluded outputs are therefore still deleted from EFS.
            Filters are not a way to hold data back on the file system.

        Warning:
            Unlike the input path, these requests leave ``delete`` at its default of True, so
            the destination is mirrored to the *filtered* subset. An object already present at
            the output prefix that the filters exclude is treated as unexpected and **deleted
            from S3** (``sync_paths`` diffs the destination listing against what was actually
            transferred). An exclude pattern therefore means "do not upload this, and remove it
            from the destination if it is already there" -- not merely "skip it". This matters
            when an output prefix is reused across runs or shared with another producer.

        Returns:
            List of data sync requests for output data.
        """
        requests = []
        temporary_request_payload_root = (
            self.configuration.output_data_sync_configuration.temporary_request_payload_path
        )
        for i, param in enumerate(
            self.demand_execution.execution_parameters.uploadable_job_param_outputs
        ):
            temporary_request_payload_path = None
            if temporary_request_payload_root:
                temporary_request_payload_path = temporary_request_payload_root / f"output_{i}/"
            requests.append(
                PrepareBatchDataSyncRequest(
                    source_path=get_efs_path(Path(param.value), True, self.efs_mount_points),
                    destination_path=S3Path(param.remote_value),
                    retain_source_data=False,
                    require_lock=False,
                    batch_size_bytes_limit=75 * BYTES_PER_GIBIBYTE,  # 75 GiB max
                    temporary_request_payload_path=temporary_request_payload_path,
                    size_only=self.configuration.output_data_sync_configuration.size_only,
                    force=self.configuration.output_data_sync_configuration.force,
                    filter_config=param.filter_config,
                )
            )
        logger.info(
            f"Generated {len(requests)} data sync requests for post-execution data sync: {requests}"  # noqa: E501
        )
        return requests

    @property
    def post_execution_remove_data_paths_requests(self) -> list[RemoveDataPathsRequest]:
        """Generates remove data paths requests for post-execution data sync

        Returns:
            list of remove data paths requests
        """
        requests = []
        if self.configuration.cleanup_inputs:
            input_paths = []
            for param in self.demand_execution.execution_parameters.downloadable_job_param_inputs:
                input_paths.append(get_efs_path(Path(param.value), True, self.efs_mount_points))
            requests.append(RemoveDataPathsRequest(paths=input_paths))

        if self.configuration.cleanup_working_dir:
            paths = [self.efs_working_path]
            # Only an isolated tmp dir belongs to this execution; the shared tmp root does not.
            if self.configuration.isolate_tmp_dir:
                paths.append(self.efs_tmp_path)
            requests.append(RemoveDataPathsRequest(paths=paths))
        return requests

    @classmethod
    def from_demand_execution(
        cls,
        demand_execution: DemandExecution,
        env_base: EnvBase,
        configuration: ContextManagerConfiguration | None = None,
    ):
        """Create a context manager from a demand execution.

        Factory method that sets up default EFS configurations and
        creates the context manager.

        Args:
            demand_execution (DemandExecution): The demand execution to manage.
            env_base (EnvBase): Environment base for resource resolution.
            configuration (Optional[ContextManagerConfiguration]): Optional context
                manager configuration.

        Returns:
            Configured DemandExecutionContextManager instance.
        """
        vol_configuration = get_batch_efs_configuration(
            env_base=env_base,
            container_path=f"/opt/efs{EFS_SCRATCH_PATH}",
            access_point_name=EFS_SCRATCH_ACCESS_POINT_NAME,
            read_only=False,
        )
        shared_vol_configuration = get_batch_efs_configuration(
            env_base=env_base,
            container_path=f"/opt/efs{EFS_SHARED_PATH}",
            access_point_name=EFS_SHARED_ACCESS_POINT_NAME,
            read_only=True,
        )
        tmp_vol_configuration = None

        logger.info(f"Using following efs configuration: {vol_configuration}")
        return DemandExecutionContextManager(
            demand_execution=demand_execution,
            scratch_vol_configuration=vol_configuration,
            shared_vol_configuration=shared_vol_configuration,
            tmp_vol_configuration=tmp_vol_configuration,
            configuration=configuration or ContextManagerConfiguration(),
            env_base=env_base,
        )


# ------------------------------------------------------------------
#  Private Functions
# ------------------------------------------------------------------


def update_demand_execution_parameter_inputs(
    demand_execution: DemandExecution,
    container_shared_path: Path,
    container_working_path: Path,
    isolate_inputs: bool = False,
) -> DemandExecution:
    """Modifies demand execution input destinations with the location of the volume configuration

    This updates the input destinations to a deterministic location under the volume configuration
    specified. This ensures that inputs shared between jobs can used the same cached results.

    The structure of the path for any input param is comprised of:
        - volume's mount_path (where on container this volume is mounted)
        - a sha256 hash value of the parmeter's remote value

    PATTERN: {MOUNT_PATH}/{SHA256_HASH(PARAM_REMOTE_VALUE)}

    Only the local path is rewritten -- any include/exclude filters on the input params are
    preserved so that they can be applied by the pre-execution data sync.

    Example:
        Given volume:
            - mount path (/opt/efs/shared)
        Given execution parameter inputs:
            - X (s3://bucket/prefix/A)
            - Y (s3://bucket/prefix/A)
            - Z (s3://bucket/prefix/B)
        Output:
           - X -> /opt/efs/shared/abcdef...AAAA
           - Y -> /opt/efs/shared/abcdef...AAAA
           - Z -> /opt/efs/shared/abcdef...BBBB

    Args:
        demand_execution (DemandExecution): Demand execution object to modify (copied)
        container_shared_path (Path): Path where the shared volume is mounted.
        container_working_path (Path): Path where the working directory is mounted.
        isolate_inputs (bool): flag to determine if inputs should be isolated

    Returns:
        a demand execution with modified execution parameter inputs
    """

    demand_execution = demand_execution.copy()
    execution_params = demand_execution.execution_parameters
    updated_params = {}
    for param in execution_params.downloadable_job_param_inputs:
        if isolate_inputs:
            local = container_working_path / param.value
            logger.info(f"Isolating input {param.name} from shared volume. Local path: {local}")
        else:
            local = container_shared_path / sha256_hexdigest(param.remote_value)
            logger.info(f"Using shared volume for input {param.name}. Local path: {local}")

        new_resolvable = Resolvable(
            local=local.as_posix(),
            remote=param.remote_value,
            include=param.include,
            exclude=param.exclude,
        )
        updated_params[param.name] = new_resolvable

    execution_params.update_params(**updated_params)
    return demand_execution


def update_demand_execution_parameter_outputs(
    demand_execution: DemandExecution,
    container_working_path: Path,
) -> DemandExecution:
    """Modifies the demand execution output's local paths relative to the container working path

    This updates the output destinations to their absolute location under the container working
    path.

    PATTERN: {CONTAINER_WORKING_PATH}/{PARAM_VALUE}

    Only the local path is rewritten -- any include/exclude filters on the output params are
    preserved so that they can be applied by the post-execution data sync.

    Example:
        Given volume:
            - mount path working dir (/opt/efs/scratch/UUID)
        Given execution parameter outputs:
            - X (s3://bucket/prefix/A)
            - Y (s3://bucket/prefix/B)
            - Z (s3://bucket/prefix/C)
        Output (local value):
           - X -> /opt/efs/scratch/UUID/X
           - Y -> /opt/efs/scratch/UUID/Y
           - Z -> /opt/efs/scratch/UUID/Z

    Args:
        demand_execution (DemandExecution): Demand execution object to modify (copied)
        container_working_path (Path): Path where the working directory is mounted.

    Returns:
        a demand execution with modified execution parameter inputs
    """

    demand_execution = demand_execution.copy()
    execution_params = demand_execution.execution_parameters
    updated_params = {
        param.name: Uploadable(
            local=(container_working_path / param.value).as_posix(),
            remote=param.remote_value,
            include=param.include,
            exclude=param.exclude,
        )
        for param in execution_params.uploadable_job_param_outputs
    }
    execution_params.update_params(**updated_params)
    return demand_execution


def get_batch_efs_configuration(
    env_base: EnvBase,
    container_path: str,
    access_point_name: str,
    file_system_name: str | None = None,
    read_only: bool = False,
) -> BatchEFSConfiguration:
    """Get a BatchEFSConfiguration by resolving resources from AWS.

    Resolves EFS file system and access point by name/tags and
    creates the corresponding batch configuration.

    Args:
        env_base (EnvBase): Environment base for tag-based resource resolution.
        container_path (str): Path where the volume will be mounted.
        access_point_name (str): Name of the EFS access point.
        file_system_name (Optional[str]): Optional file system name to resolve.
        read_only (bool): Whether the mount should be read-only.

    Returns:
        Configured BatchEFSConfiguration instance.
    """
    # TODO: add support for file_system_name (learn how to resolve file system name)
    if file_system_name:
        file_system_name = env_base.get_resource_name(file_system_name)
        file_system = get_efs_file_system(name=file_system_name, tags={"env_base": env_base})
        file_system_id = file_system["FileSystemId"]
        logger.info(
            f"Using file system {file_system_id} with name {file_system_name}. "
            f"Will search for access point {access_point_name}."
        )
    else:
        logger.info(
            f"No file system name provided. "
            f"Will search for access point {access_point_name} directly."
        )
        file_system_id = None

    access_point = get_efs_access_point(
        file_system_id=file_system_id,
        access_point_name=access_point_name,
        access_point_tags={"env_base": env_base},
    )
    logger.info(f"Using access point {access_point_name}")
    return BatchEFSConfiguration.build(
        access_point=access_point["AccessPointId"],
        mount_path=container_path,
        read_only=read_only,
    )


def generate_batch_job_builder(  # noqa: C901
    demand_execution: DemandExecution,
    env_base: EnvBase,
    working_path: EFSPath,
    tmp_path: EFSPath,
    scratch_mount_point: MountPointConfiguration,
    shared_mount_point: MountPointConfiguration,
    tmp_mount_point: MountPointConfiguration | None = None,
    env_file_write_mode: EnvFileWriteMode = EnvFileWriteMode.ALWAYS,
) -> BatchJobBuilder:
    """Generate a BatchJobBuilder for the demand execution.

    Creates a fully configured BatchJobBuilder with:
    - Command construction with pre-commands for setup
    - Environment variable handling (direct or via env file)
    - Volume and mount point configurations
    - Resource requirements from demand execution

    Args:
        demand_execution (DemandExecution): The demand execution to build a job for.
        env_base (EnvBase): Environment base for resource naming.
        working_path (EFSPath): EFS path for the working directory.
        tmp_path (EFSPath): EFS path for temporary files.
        scratch_mount_point (MountPointConfiguration): Mount configuration for scratch volume.
        shared_mount_point (MountPointConfiguration): Mount configuration for shared volume.
        tmp_mount_point (Optional[MountPointConfiguration]): Optional mount configuration
            for tmp volume.
        env_file_write_mode (EnvFileWriteMode): How to handle environment variable files.

    Returns:
        Configured BatchJobBuilder ready for job submission.

    Raises:
        ValueError: If no command is specified in the demand execution.
    """
    logger.info("Constructing BatchJobBuilder instance")

    demand_execution = demand_execution.copy()
    efs_mount_points = [scratch_mount_point, shared_mount_point]
    if tmp_mount_point is not None:
        efs_mount_points.append(tmp_mount_point)
    logger.info(f"Resolving local paths of working dir = {working_path} and tmp dir = {tmp_path}")
    container_working_path = get_local_path(working_path, mount_points=efs_mount_points)
    container_tmp_path = get_local_path(tmp_path, mount_points=efs_mount_points)

    logger.info(f"Setting container working directory = {container_working_path}")

    EXECUTION_ID_VAR = "EXECUTION_ID"
    WORKING_DIR_VAR = "WORKING_DIR"
    TMPDIR_VAR = "TMPDIR"

    environment: dict[str, str] = {
        EXECUTION_ID_VAR: demand_execution.execution_id,
        WORKING_DIR_VAR: f"{container_working_path}",
        TMPDIR_VAR: f"{container_tmp_path}",
    }

    for job_param in demand_execution.execution_parameters.job_params:
        job_param.update_environment(environment)

    logger.info(f"Environment updated with {len(environment)} environment variables.")

    pre_commands = [
        f"mkdir -p ${{{WORKING_DIR_VAR}}}".split(" "),
        f"mkdir -p ${{{TMPDIR_VAR}}}".split(" "),
        f"cd ${{{WORKING_DIR_VAR}}}".split(" "),
    ]

    logger.info(f"Initial pre-commands: {pre_commands}")

    command = deepcopy(demand_execution.execution_parameters.command)
    if not command:
        logger.warning("No command specified, trying to resolve from manifest")
        # TODO: add logic to resolve default command from manifest
        raise ValueError("Must specify command for demand execution")

    logger.info(f"Command extracted from demand execution: {command}")

    # ------------------------------------------------------------------
    ##  Environment File Conditional Configuration Logic
    #
    # This step tries to write the environment variables to a file that will be mounted
    # to the container at runtime. This only works if the local machine that runs this code
    # has access to EFS file system.
    #
    logger.info(
        "Attempting to create environment file for environment variables. "
        f"Using {working_path} directory to write file."
    )
    # Here we define three path variables. They point to env file from the perspective of:
    #   1. The container path
    #   2. An EFS URI (pointing to location on EFS file system)
    #   3. The (future) path on the local machine running this code.
    container_environment_file = container_working_path / ".demand.env"
    efs_environment_file_uri = get_efs_path(
        container_environment_file, mount_points=efs_mount_points
    )
    local_environment_file = get_local_path(efs_environment_file_uri, raise_if_unmounted=False)

    # If the local environment file is not None, then the file is writable from this local machine
    # We will now write a portion of environment variables to files that can be written.
    if local_environment_file is None or env_file_write_mode == EnvFileWriteMode.NEVER:
        # If the environment file cannot be written to, then the environment variables are
        # passed directly to the container. This is a fallback option and will fail if the
        # environment variables are too long.
        if local_environment_file is None:
            reason = f"Could not write environment variables to file {efs_environment_file_uri}."
        else:
            reason = "Environment file write mode set to NEVER."

        logger.warning(
            f"{reason} Environment variables will be passed directly to the container. "
            "THIS MAY CAUSE THE CONTAINER TO FAIL IF THE ENVIRONMENT VARIABLES "
            "ARE LONGER THAN 8192 CHARACTERS!!!"
        )

    else:
        if env_file_write_mode == EnvFileWriteMode.IF_REQUIRED:
            env_size = sum([sys.getsizeof(k) + sys.getsizeof(v) for k, v in environment.items()])

            if env_size > 8192 * 0.9:
                logger.info(
                    f"Environment variables are too large to pass directly to container "
                    "(> 90% of 8192). Writing environment variables to file "
                    f"{efs_environment_file_uri}."
                )
                confirm_write = True
            else:
                confirm_write = False
        elif env_file_write_mode == EnvFileWriteMode.ALWAYS:
            logger.info(f"Writing environment variables to file {efs_environment_file_uri}.")
            confirm_write = True

        if confirm_write:
            # Steps for writing environment variables to file:
            #   1. Identify all environment variables that are not referenced in the command
            #       if not referenced, then add to environment file.
            #   2. Write environment file
            #   3. Add environment file to command
            ENVIRONMENT_FILE_VAR = "_ENVIRONMENT_FILE"

            # Step 1:, split environment variables based on reference are referenced in the command
            writable_environment = environment.copy()
            required_environment: dict[str, str] = {}
            for arg in command + [_ for c in pre_commands for _ in c]:
                for match in re.findall(r"\$\{?([\w]+)\}?", arg):
                    if match in writable_environment:
                        required_environment[match] = writable_environment.pop(match)

            # Add the environment file variable to the required environment variables
            environment = required_environment.copy()
            environment[ENVIRONMENT_FILE_VAR] = container_environment_file.as_posix()

            # Step 2: write to the environment file
            local_environment_file.parent.mkdir(parents=True, exist_ok=True)
            write_env_file(writable_environment, local_environment_file)

            # Finally, add the environment file to the command
            pre_commands.append(f". ${{{ENVIRONMENT_FILE_VAR}}}".split(" "))

    # ------------------------------------------------------------------

    command_string = " && ".join([" ".join(_) for _ in pre_commands + [command]])
    logger.info(f"Final command string created: '{command_string}'")
    vol_configurations = [
        BatchEFSConfiguration(scratch_mount_point, read_only=False),
        BatchEFSConfiguration(shared_mount_point, read_only=True),
    ]
    if tmp_mount_point:
        vol_configurations.append(BatchEFSConfiguration(tmp_mount_point, read_only=False))
    logger.info("Constructing BatchJobBuilder instance...")
    if demand_execution.execution_platform.aws_batch is None:
        raise ValueError(
            "Demand execution has no aws_batch execution platform configuration: "
            f"{demand_execution.execution_platform}"
        )

    job_definition_name = env_base.get_job_name(
        demand_execution.execution_type, demand_execution.get_execution_hash(False)
    )
    # Fail here rather than minutes later at container start. The job definition name
    # carries the caller's execution_type, so an over-long one would otherwise surface
    # as an efs-utils "File name too long" mount failure naming nothing responsible.
    check_ecs_volume_component_budget(
        job_definition_name=job_definition_name,
        volume_names=[str(_.volume["name"]) for _ in vol_configurations],
    )

    return BatchJobBuilder(
        image=demand_execution.execution_image,
        job_definition_name=job_definition_name,
        job_name=env_base.get_job_name(
            demand_execution.execution_type, demand_execution.get_execution_hash(True)
        ),
        command=["/bin/bash", "-c", command_string],
        environment=environment,
        job_definition_tags={"USER": demand_execution.execution_metadata.user or "unknown"},
        resource_requirements=to_resource_requirements(
            gpu=demand_execution.resource_requirements.gpu,
            memory=demand_execution.resource_requirements.memory,
            vcpus=demand_execution.resource_requirements.vcpus,
        ),
        mount_points=[_.mount_point for _ in vol_configurations],
        volumes=[_.volume for _ in vol_configurations],
        env_base=env_base,
        # TODO: need to make this configurable
        privileged=True,
        job_role_arn=demand_execution.execution_platform.aws_batch.job_role
        if demand_execution.execution_platform.aws_batch
        else None,
    )


def get_batch_job_queue_name(demand_execution: DemandExecution):
    """Get the batch job queue name from a demand execution.

    Args:
        demand_execution (DemandExecution): The demand execution to get the queue name from.

    Returns:
        The AWS Batch job queue name.

    Raises:
        ValueError: If the demand execution lacks an AWS Batch platform.
    """
    aws_batch_exec_platform = demand_execution.execution_platform.aws_batch
    if aws_batch_exec_platform is None:
        raise ValueError("Demand execution does not have an AWS Batch execution platform")
    return aws_batch_exec_platform.job_queue_name
