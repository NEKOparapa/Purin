"""组装事件存储、记忆后台任务、感知后台任务和会话调度器。"""

from pathlib import Path

from purin.agent import Model
from purin.application.paths import _memory_root, _path
from purin.config.models import (
    ConfigError,
    EventSettings,
)
from purin.events.ingress import EventGateway
from purin.events.runtime import OutputRouter, RunnerFactory, RunScheduler
from purin.events.runtime.memory_worker import MemoryWorker
from purin.events.runtime.perception_worker import PerceptionWorker
from purin.events.runtime.support_worker import SupportWorker
from purin.events.storage.sqlite import SQLiteStore
from purin.memory import MemoryVault


def create_store(settings: EventSettings, *, base_dir: str | Path = ".") -> SQLiteStore:
    """创建事件存储；调用方使用 with 或 close 管理生命周期。"""
    path: str | Path = ":memory:"
    if settings.database_path != ":memory:":
        path = _path(settings.database_path, base_dir)
        path.parent.mkdir(parents=True, exist_ok=True)
    return SQLiteStore(
        path,
        max_event_bytes=settings.max_event_bytes,
        timezone=settings.perception.timezone,
        records_storage_path=_path(settings.memory.records_storage_path, base_dir),
    )


def create_scheduler(
    settings: EventSettings,
    gateway: EventGateway,
    runner_factory: RunnerFactory,
    *,
    main_model: Model | None = None,
    memory_model: Model | None = None,
    perception_model: Model | None = None,
    support_model: Model | None = None,
    base_dir: str | Path = ".",
) -> RunScheduler:
    """将存储之外的事件运行参数集中应用到调度、资料组装和输出组件。"""
    timezone = settings.perception.timezone
    memory = settings.memory
    vaults: dict[str, MemoryVault] = {}
    if memory.enabled:
        roots = {user: _memory_root(path, base_dir) for user, path in memory.user_dirs.items()}
        paths = list(roots.values())
        if any(
            left.is_relative_to(right) or right.is_relative_to(left)
            for index, left in enumerate(paths)
            for right in paths[index + 1 :]
        ):
            raise ConfigError("Memory directories must be separate and cannot overlap")
        for user, root in roots.items():
            vault = MemoryVault(
                root, timezone=timezone, git_snapshot_enabled=memory.git_snapshot_enabled
            )
            vault.initialize()
            vault.retire_generated_activity()
            vault.initialize_templates()
            vaults[user] = vault
    memory_worker = None
    perception_worker = None
    if vaults:
        if memory.model is not None and memory_model is None:
            raise ConfigError("Configured memory model requires memory_model")
        model = memory_model or main_model
        if model is None:
            raise ConfigError("Enabled memory directories require a memory or main model")
        memory_worker = MemoryWorker(
            gateway.store,
            vaults,
            model,
            memory,
            timezone=timezone,
            keep_active_daily_days=settings.perception_agent.keep_active_daily_days,
        )
        perception_cfg = settings.perception_agent
        if perception_cfg.enabled:
            if perception_cfg.model is not None and perception_model is None:
                raise ConfigError("Configured perception model requires perception_model")
            p_model = perception_model or main_model
            if p_model is None:
                raise ConfigError("Enabled perception agent requires a perception or main model")
            perception_worker = PerceptionWorker(
                gateway.store,
                vaults,
                p_model,
                perception_cfg,
                timezone=timezone,
                prompt_budgets=memory.prompt_budgets,
            )
    support = settings.support_agent
    gateway.store.support.configure(support, set(vaults))
    support_worker = None
    if settings.support_active:
        if (
            support.mode != "observe"
            and support_model is None
            and (support.model or main_model is None)
        ):
            raise ConfigError("Support agent needs a configured model")
        for vault in vaults.values():
            vault.initialize_support_plan()
        support_worker = SupportWorker(
            gateway.store, vaults, support_model or main_model
        )
    return RunScheduler(
        gateway,
        runner_factory,
        support_worker=support_worker,
        memory_vaults=vaults,
        memory_worker=memory_worker,
        perception_worker=perception_worker,
        memory_prompt_budgets=memory.prompt_budgets,
        output_router=OutputRouter(gateway.store, delivery_timeout=settings.delivery_timeout),
        max_concurrency=settings.max_concurrency,
        poll_interval=settings.poll_interval,
        lease_seconds=settings.lease_seconds,
        delivery_retry_interval=settings.delivery_retry_interval,
    )
