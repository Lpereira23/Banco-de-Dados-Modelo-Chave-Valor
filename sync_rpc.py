import json
from typing import Any, Callable

import grpc


SERVICE_NAME = "distributeddatabase.DatabaseService"
EXPORT_STATE_METHOD = "ExportState"
SYNC_FROM_PEER_METHOD = "SyncFromPeer"


def json_serializer(payload: dict[str, Any]) -> bytes:
    return json.dumps(payload).encode("utf-8")


def json_deserializer(payload: bytes) -> dict[str, Any]:
    if not payload:
        return {}

    return json.loads(payload.decode("utf-8"))


def method_path(method_name: str) -> str:
    return f"/{SERVICE_NAME}/{method_name}"


def call_json_rpc(
    node_address: str,
    method_name: str,
    payload: dict[str, Any],
    timeout: int,
) -> dict[str, Any]:
    with grpc.insecure_channel(node_address) as channel:
        rpc = channel.unary_unary(
            method_path(method_name),
            request_serializer=json_serializer,
            response_deserializer=json_deserializer,
        )
        return rpc(payload, timeout=timeout)


def build_sync_handlers(
    export_state_handler: Callable[[dict[str, Any], Any], dict[str, Any]],
    sync_from_peer_handler: Callable[[dict[str, Any], Any], dict[str, Any]],
) -> grpc.GenericRpcHandler:
    return grpc.method_handlers_generic_handler(
        SERVICE_NAME,
        {
            EXPORT_STATE_METHOD: grpc.unary_unary_rpc_method_handler(
                export_state_handler,
                request_deserializer=json_deserializer,
                response_serializer=json_serializer,
            ),
            SYNC_FROM_PEER_METHOD: grpc.unary_unary_rpc_method_handler(
                sync_from_peer_handler,
                request_deserializer=json_deserializer,
                response_serializer=json_serializer,
            ),
        },
    )
