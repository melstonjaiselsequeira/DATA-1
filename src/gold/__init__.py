"""Gold Medallion layer engine and tenant isolation guards."""

from src.gold.engine import GoldDDL, apply_gold_config, build_gold_ddl
from src.gold.guards import (
    TenantIsolationViolationError,
    assert_gold_tenant_isolation,
    check_sql_group_by_tenant,
    validate_gold_tenant_isolation,
)

__all__ = [
    "GoldDDL",
    "TenantIsolationViolationError",
    "apply_gold_config",
    "assert_gold_tenant_isolation",
    "build_gold_ddl",
    "check_sql_group_by_tenant",
    "validate_gold_tenant_isolation",
]
