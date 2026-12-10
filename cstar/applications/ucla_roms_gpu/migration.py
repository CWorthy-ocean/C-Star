import typing as t

from cstar.applications.ucla_roms_gpu.models import APP_NAME
from cstar.base.adapter import SchemaAdapter
from cstar.roms.outputs import DEFAULT_CHILD_NAME

APP_UCLA_ROMS_GPU_SCHEMA_1_0_0: t.Final[str] = "1.0.0"
APP_UCLA_ROMS_GPU_SCHEMA_2_0_0: t.Final[str] = "2.0.0"


class UclaRomsGpuSchemaAdapterV1V2(SchemaAdapter):
    """Schema migration from schema version `1.0.0` to `2.0.0`.

    Adapting `1.0.0` to `2.0.0`:
    - `nesting_info` is keyed by child name. The one dataset becomes the child
      named `child`; an absent `nesting_info` is removed.
    """

    @classmethod
    def application(cls) -> str:
        return APP_NAME

    @classmethod
    def source(cls) -> str:
        return APP_UCLA_ROMS_GPU_SCHEMA_1_0_0

    @classmethod
    def target(cls) -> str:
        return APP_UCLA_ROMS_GPU_SCHEMA_2_0_0

    @classmethod
    def _migrate_schema(cls, model: dict[str, t.Any]) -> dict[str, t.Any]:
        if (nesting_info := model.pop("nesting_info", None)) is not None:
            model["nesting_info"] = {DEFAULT_CHILD_NAME: nesting_info}
        return {**model}
