"""Build the connector management, discovery and invocation tools for a conversation."""

from __future__ import annotations

from typing import Any

from purin.agent import Tool
from purin.events.integrations.connectors import ConnectorManager
from purin.events.storage.sqlite import SQLiteStore

from .common import ConnectorScope
from .credentials import ConnectorCredentialSaveRequest, connector_credential_save_tool
from .device_calls import DeviceConnectorCalls
from .listing import ConnectorListRequest, RequestedGrants, connector_list_tool
from .mcp import McpRequest, mcp_tool
from .setup import ConnectorSetupRequest, ConnectorSourceInput, connector_setup_tool

__all__ = [
    "ConnectorCredentialSaveRequest",
    "ConnectorListRequest",
    "ConnectorScope",
    "ConnectorSetupRequest",
    "ConnectorSourceInput",
    "DeviceConnectorCalls",
    "McpRequest",
    "RequestedGrants",
    "connector_credential_save_tool",
    "connector_list_tool",
    "connector_setup_tool",
    "create_connector_tools",
    "connector_access_tools",
    "connector_management_tools",
    "mcp_tool",
]


def create_connector_tools(
    store: SQLiteStore,
    conversation_id: str,
    manager: ConnectorManager,
    device_calls: DeviceConnectorCalls | None,
) -> tuple[Tool[Any], ...]:
    scope = ConnectorScope.resolve(store, conversation_id)
    listing, invoke = connector_access_tools(store, scope, manager, device_calls)
    return (listing, *connector_management_tools(store, scope, manager), invoke)


def connector_management_tools(
    store: SQLiteStore, scope: ConnectorScope, manager: ConnectorManager
) -> tuple[Tool[Any], ...]:
    return (
        connector_setup_tool(store, scope, manager),
        connector_credential_save_tool(store, scope, manager),
    )


def connector_access_tools(
    store: SQLiteStore, scope: ConnectorScope, manager: ConnectorManager,
    device_calls: DeviceConnectorCalls | None,
) -> tuple[Tool[ConnectorListRequest], Tool[McpRequest]]:
    return (
        connector_list_tool(
            store, scope,
            device_calls.bindings if device_calls else (),
            device_calls.capabilities if device_calls else None,
        ),
        mcp_tool(store, scope, manager, device_calls),
    )
