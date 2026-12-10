"""Build the connector discovery and invocation tools for a conversation."""

from __future__ import annotations

from typing import Any

from purin.agent import Tool
from purin.events.integrations.connectors import ConnectorManager
from purin.events.storage.sqlite import SQLiteStore

from .common import ConnectorScope
from .device_calls import DeviceConnectorCalls
from .listing import ConnectorListRequest, RequestedGrants, connector_list_tool
from .mcp import McpRequest, mcp_tool

__all__ = [
    "ConnectorListRequest",
    "ConnectorScope",
    "DeviceConnectorCalls",
    "McpRequest",
    "RequestedGrants",
    "connector_access_tools",
    "connector_list_tool",
    "create_connector_tools",
    "mcp_tool",
]


def create_connector_tools(
    store: SQLiteStore,
    conversation_id: str,
    manager: ConnectorManager,
    device_calls: DeviceConnectorCalls | None,
) -> tuple[Tool[Any], ...]:
    scope = ConnectorScope.resolve(store, conversation_id)
    return connector_access_tools(store, scope, manager, device_calls)


def connector_access_tools(
    store: SQLiteStore,
    scope: ConnectorScope,
    manager: ConnectorManager,
    device_calls: DeviceConnectorCalls | None,
) -> tuple[Tool[ConnectorListRequest], Tool[McpRequest]]:
    return (
        connector_list_tool(
            store,
            scope,
            device_calls.bindings if device_calls else (),
            device_calls.capabilities if device_calls else None,
        ),
        mcp_tool(store, scope, manager, device_calls),
    )
