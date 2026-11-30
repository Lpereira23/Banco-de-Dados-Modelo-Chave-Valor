import argparse
from concurrent import futures
import threading
from typing import Sequence
import grpc
import database_pb2
import database_pb2_grpc
from lamport import LamportClock
from pending_replication import PendingReplicationStore
from storage import JsonStorage
from sync_rpc import EXPORT_STATE_METHOD, build_sync_handlers, call_json_rpc


class DatabaseNode(database_pb2_grpc.DatabaseServiceServicer):
    REPLICATION_TIMEOUT_SECONDS = 3
    REPLICATION_RETRY_INTERVAL_SECONDS = 5

    def __init__(self, node_id: str, peers: Sequence[str], data_dir: str = "data"):
        self.node_id = node_id
        self.peers = list(peers)
        self.clock = LamportClock()
        self.storage = JsonStorage(node_id, data_dir=data_dir)
        self.pending_replications = PendingReplicationStore(node_id, data_dir=data_dir)
        self._stop_event = threading.Event()
        self._retry_thread = threading.Thread(
            target=self._retry_pending_replications,
            daemon=True,
        )
        self._retry_thread.start()

        print(f"[{self.node_id}] Node started.")
        print(f"[{self.node_id}] Configured peers: {self.peers}")
        print(
            f"[{self.node_id}] Pending replications: "
            f"{self.pending_replications.count()}"
        )

    def Put(self, request, context):
        clock = self.clock.tick()

        self.storage.put(
            key=request.key,
            value=request.value,
            clock=clock,
            origin_node_id=self.node_id,
        )

        successes, failures = self._replicate(
            operation="PUT",
            key=request.key,
            value=request.value,
            clock=clock,
        )
        self._store_failed_replications("PUT", request.key, request.value, clock, failures)

        message = self._replication_message("PUT", successes, failures)

        return database_pb2.OperationResponse(
            success=True,
            message=message,
            clock=clock,
            node_id=self.node_id,
        )

    def Get(self, request, context):
        clock = self.clock.tick()
        item = self.storage.get(request.key)

        if item is None:
            return database_pb2.GetResponse(
                found=False,
                key=request.key,
                value="",
                clock=clock,
                node_id=self.node_id,
                message=f"Key '{request.key}' not found on {self.node_id}.",
            )

        return database_pb2.GetResponse(
            found=True,
            key=request.key,
            value=item["value"],
            clock=item["clock"],
            node_id=item["node_id"],
            message=f"Key '{request.key}' found on {self.node_id}.",
        )

    def Delete(self, request, context):
        clock = self.clock.tick()

        self.storage.delete(
            key=request.key,
            clock=clock,
            origin_node_id=self.node_id,
        )

        successes, failures = self._replicate(
            operation="DELETE",
            key=request.key,
            value="",
            clock=clock,
        )
        self._store_failed_replications("DELETE", request.key, "", clock, failures)

        message = self._replication_message("DELETE", successes, failures)

        return database_pb2.OperationResponse(
            success=True,
            message=message,
            clock=clock,
            node_id=self.node_id,
        )

    def Replicate(self, request, context):
        local_clock = self.clock.update(request.clock)
        operation = request.operation.upper()

        if operation == "PUT":
            applied = self.storage.put(
                key=request.key,
                value=request.value,
                clock=request.clock,
                origin_node_id=request.origin_node_id,
            )
        elif operation == "DELETE":
            applied = self.storage.delete(
                key=request.key,
                clock=request.clock,
                origin_node_id=request.origin_node_id,
            )
        else:
            return database_pb2.OperationResponse(
                success=False,
                message=f"Invalid replication operation: {request.operation}.",
                clock=local_clock,
                node_id=self.node_id,
            )

        message = (
            f"Replication {operation} applied on {self.node_id}."
            if applied
            else f"Replication {operation} ignored on {self.node_id}; a newer version already exists."
        )

        return database_pb2.OperationResponse(
            success=True,
            message=message,
            clock=local_clock,
            node_id=self.node_id,
        )

    def Ping(self, request, context):
        clock = self.clock.tick()

        return database_pb2.PingResponse(
            alive=True,
            node_id=self.node_id,
            clock=clock,
            message=f"{self.node_id} is alive.",
        )

    def ExportState(self, request: dict, context) -> dict:
        clock = self.clock.tick()

        return {
            "success": True,
            "node_id": self.node_id,
            "clock": clock,
            "items": self.storage.all_data(),
        }

    def SyncFromPeer(self, request: dict, context) -> dict:
        peer = request.get("peer")

        if not peer:
            return {
                "success": False,
                "node_id": self.node_id,
                "message": "Missing peer address.",
                "applied": 0,
                "ignored": 0,
            }

        try:
            response = call_json_rpc(
                node_address=peer,
                method_name=EXPORT_STATE_METHOD,
                payload={"requester_node_id": self.node_id},
                timeout=self.REPLICATION_TIMEOUT_SECONDS,
            )
        except grpc.RpcError as error:
            return {
                "success": False,
                "node_id": self.node_id,
                "message": f"Failed to sync from {peer}: {error.details()}",
                "applied": 0,
                "ignored": 0,
            }

        if not response.get("success"):
            return {
                "success": False,
                "node_id": self.node_id,
                "message": response.get("message", f"Peer {peer} rejected sync."),
                "applied": 0,
                "ignored": 0,
            }

        applied = 0
        ignored = 0
        max_received_clock = 0

        for key, item in response.get("items", {}).items():
            item_clock = int(item.get("clock", 0))
            item_node_id = item.get("node_id", "")
            max_received_clock = max(max_received_clock, item_clock)

            if item.get("deleted", False):
                updated = self.storage.delete(
                    key=key,
                    clock=item_clock,
                    origin_node_id=item_node_id,
                )
            else:
                updated = self.storage.put(
                    key=key,
                    value=item.get("value", ""),
                    clock=item_clock,
                    origin_node_id=item_node_id,
                )

            if updated:
                applied += 1
            else:
                ignored += 1

        if max_received_clock:
            self.clock.update(max_received_clock)

        return {
            "success": True,
            "node_id": self.node_id,
            "message": f"Synced {self.node_id} from {peer}.",
            "applied": applied,
            "ignored": ignored,
            "source_node_id": response.get("node_id", peer),
        }

    def _replicate(self, operation: str, key: str, value: str, clock: int):
        if not self.peers:
            return [], []

        with futures.ThreadPoolExecutor(max_workers=len(self.peers)) as executor:
            results = executor.map(
                lambda peer: self._replicate_to_peer(peer, operation, key, value, clock),
                self.peers,
            )

        successes = []
        failures = []

        for peer, success in results:
            if success:
                successes.append(peer)
            else:
                failures.append(peer)

        return successes, failures

    def _replicate_to_peer(
        self,
        peer: str,
        operation: str,
        key: str,
        value: str,
        clock: int,
        origin_node_id: str | None = None,
    ):
        try:
            with grpc.insecure_channel(peer) as channel:
                stub = database_pb2_grpc.DatabaseServiceStub(channel)
                response = stub.Replicate(
                    database_pb2.ReplicationRequest(
                        operation=operation,
                        key=key,
                        value=value,
                        clock=clock,
                        origin_node_id=origin_node_id or self.node_id,
                    ),
                    timeout=self.REPLICATION_TIMEOUT_SECONDS,
                )

            return peer, response.success
        except grpc.RpcError:
            return peer, False

    def _store_failed_replications(
        self,
        operation: str,
        key: str,
        value: str,
        clock: int,
        failures: list[str],
    ) -> None:
        for peer in failures:
            self.pending_replications.add(
                peer=peer,
                operation=operation,
                key=key,
                value=value,
                clock=clock,
                origin_node_id=self.node_id,
            )
            print(
                f"[{self.node_id}] Stored pending replication "
                f"{operation} {key} for {peer}."
            )

    def _retry_pending_replications(self) -> None:
        while not self._stop_event.wait(self.REPLICATION_RETRY_INTERVAL_SECONDS):
            for item in self.pending_replications.all():
                peer, success = self._replicate_to_peer(
                    peer=item["peer"],
                    operation=item["operation"],
                    key=item["key"],
                    value=item["value"],
                    clock=item["clock"],
                    origin_node_id=item["origin_node_id"],
                )

                if success:
                    self.pending_replications.remove(item["id"])
                    print(
                        f"[{self.node_id}] Pending replication "
                        f"{item['operation']} {item['key']} delivered to {peer}."
                    )

    def _replication_message(self, operation: str, successes: list[str], failures: list[str]):
        message = f"{operation} applied on {self.node_id}. Successful replicas: {successes}."

        if failures:
            message += f" Failed replicas stored for retry: {failures}."

        return message

    def stop(self) -> None:
        self._stop_event.set()


def serve(node_id: str, port: int, peers: Sequence[str], data_dir: str):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    database_node = DatabaseNode(node_id=node_id, peers=peers, data_dir=data_dir)

    database_pb2_grpc.add_DatabaseServiceServicer_to_server(
        database_node,
        server,
    )
    server.add_generic_rpc_handlers(
        (
            build_sync_handlers(
                database_node.ExportState,
                database_node.SyncFromPeer,
            ),
        )
    )

    server.add_insecure_port(f"[::]:{port}")
    server.start()

    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        server.stop(0)
    finally:
        database_node.stop()


def main():
    parser = argparse.ArgumentParser(description="Distributed database node")

    parser.add_argument(
        "--id",
        required=True,
        help="Node identifier. Example: node1",
    )

    parser.add_argument(
        "--port",
        required=True,
        type=int,
        help="Port used by this node. Example: 50051",
    )

    parser.add_argument(
        "--peers",
        nargs="*",
        default=[],
        help="Other nodes. Example: localhost:50052 localhost:50053",
    )

    parser.add_argument(
        "--data-dir",
        default="data",
        help="Directory used to store local JSON data. Default: data",
    )

    args = parser.parse_args()

    serve(
        node_id=args.id,
        port=args.port,
        peers=args.peers,
        data_dir=args.data_dir,
    )


if __name__ == "__main__":
    main()
