from __future__ import annotations

import argparse
import csv
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

import grpc

import database_pb2
import database_pb2_grpc
from sync_rpc import SYNC_FROM_PEER_METHOD, call_json_rpc


RPC_TIMEOUT_SECONDS = 3
PROJECT_DIR = Path(__file__).resolve().parent


class ManagedNode:
    def __init__(self, node_id: str, port: int, peers: list[str], data_dir: Path):
        self.node_id = node_id
        self.port = port
        self.address = f"localhost:{port}"
        self.peers = peers
        self.data_dir = data_dir
        self.process: subprocess.Popen | None = None
        self.log_file = None

    def start(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        log_path = self.data_dir / f"{self.node_id}.log"
        self.log_file = open(log_path, "w", encoding="utf-8")

        args = [
            sys.executable,
            "node.py",
            "--id",
            self.node_id,
            "--port",
            str(self.port),
            "--data-dir",
            str(self.data_dir),
        ]

        if self.peers:
            args.append("--peers")
            args.extend(self.peers)

        self.process = subprocess.Popen(
            args,
            cwd=PROJECT_DIR,
            stdout=self.log_file,
            stderr=subprocess.STDOUT,
            text=True,
        )

    def stop(self) -> None:
        if self.process and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)

        if self.log_file:
            self.log_file.close()


def wait_for_node(address: str, timeout_seconds: float = 10) -> None:
    deadline = time.perf_counter() + timeout_seconds
    last_error = "node did not respond"

    while time.perf_counter() < deadline:
        try:
            ping(address)
            return
        except grpc.RpcError as error:
            last_error = error.details() or str(error)
            time.sleep(0.2)

    raise RuntimeError(f"Timed out waiting for {address}: {last_error}")


def ping(address: str) -> None:
    with grpc.insecure_channel(address) as channel:
        stub = database_pb2_grpc.DatabaseServiceStub(channel)
        stub.Ping(
            database_pb2.PingRequest(node_id="benchmark"),
            timeout=RPC_TIMEOUT_SECONDS,
        )


def put(address: str, key: str, value: str) -> database_pb2.OperationResponse:
    with grpc.insecure_channel(address) as channel:
        stub = database_pb2_grpc.DatabaseServiceStub(channel)
        return stub.Put(
            database_pb2.PutRequest(key=key, value=value),
            timeout=RPC_TIMEOUT_SECONDS,
        )


def get(address: str, key: str) -> database_pb2.GetResponse:
    with grpc.insecure_channel(address) as channel:
        stub = database_pb2_grpc.DatabaseServiceStub(channel)
        return stub.Get(
            database_pb2.GetRequest(key=key),
            timeout=RPC_TIMEOUT_SECONDS,
        )


def timed(callable_obj, *args):
    start = time.perf_counter()
    result = callable_obj(*args)
    elapsed_ms = (time.perf_counter() - start) * 1000
    return result, elapsed_ms


def summarize_latencies(scenario: str, latencies: list[float]) -> list[dict[str, Any]]:
    return [
        {
            "scenario": scenario,
            "metric": "operations",
            "value": len(latencies),
            "unit": "count",
        },
        {
            "scenario": scenario,
            "metric": "average_latency",
            "value": round(statistics.mean(latencies), 3),
            "unit": "ms",
        },
        {
            "scenario": scenario,
            "metric": "min_latency",
            "value": round(min(latencies), 3),
            "unit": "ms",
        },
        {
            "scenario": scenario,
            "metric": "max_latency",
            "value": round(max(latencies), 3),
            "unit": "ms",
        },
    ]


def single_node_put_benchmark(data_root: Path, iterations: int) -> list[dict[str, Any]]:
    node1 = ManagedNode("node1", 51051, [], data_root / "single")
    node1.start()

    try:
        wait_for_node(node1.address)
        latencies = []

        for index in range(iterations):
            _, elapsed_ms = timed(put, node1.address, f"single-{index}", "value")
            latencies.append(elapsed_ms)

        return summarize_latencies("single_node_put", latencies)
    finally:
        node1.stop()


def replicated_put_benchmark(data_root: Path, iterations: int) -> list[dict[str, Any]]:
    node1 = ManagedNode("node1", 51061, ["localhost:51062"], data_root / "replicated")
    node2 = ManagedNode("node2", 51062, ["localhost:51061"], data_root / "replicated")
    node2.start()
    node1.start()

    try:
        wait_for_node(node1.address)
        wait_for_node(node2.address)
        latencies = []

        for index in range(iterations):
            _, elapsed_ms = timed(put, node1.address, f"replicated-{index}", "value")
            latencies.append(elapsed_ms)

        return summarize_latencies("replicated_put_two_nodes", latencies)
    finally:
        node1.stop()
        node2.stop()


def offline_recovery_benchmark(data_root: Path) -> list[dict[str, Any]]:
    node1 = ManagedNode("node1", 51071, ["localhost:51072"], data_root / "offline")
    node2 = ManagedNode("node2", 51072, ["localhost:51071"], data_root / "offline")
    key = "offline-recovery"
    node1.start()

    try:
        wait_for_node(node1.address)
        response, put_elapsed_ms = timed(put, node1.address, key, "value")

        start_recovery = time.perf_counter()
        node2.start()
        wait_for_node(node2.address)

        found = False
        deadline = time.perf_counter() + 15

        while time.perf_counter() < deadline:
            get_response = get(node2.address, key)
            if get_response.found:
                found = True
                break
            time.sleep(0.5)

        recovery_ms = (time.perf_counter() - start_recovery) * 1000

        return [
            {
                "scenario": "offline_peer_recovery",
                "metric": "initial_put_latency",
                "value": round(put_elapsed_ms, 3),
                "unit": "ms",
            },
            {
                "scenario": "offline_peer_recovery",
                "metric": "stored_for_retry",
                "value": "Failed replicas stored for retry" in response.message,
                "unit": "boolean",
            },
            {
                "scenario": "offline_peer_recovery",
                "metric": "recovered",
                "value": found,
                "unit": "boolean",
            },
            {
                "scenario": "offline_peer_recovery",
                "metric": "recovery_time",
                "value": round(recovery_ms, 3),
                "unit": "ms",
            },
        ]
    finally:
        node1.stop()
        node2.stop()


def explicit_sync_benchmark(data_root: Path) -> list[dict[str, Any]]:
    node1 = ManagedNode("node1", 51081, [], data_root / "sync")
    node2 = ManagedNode("node2", 51082, [], data_root / "sync")
    key = "manual-sync"
    node1.start()
    node2.start()

    try:
        wait_for_node(node1.address)
        wait_for_node(node2.address)
        put(node1.address, key, "value")
        before_sync = get(node2.address, key).found

        response, sync_elapsed_ms = timed(
            call_json_rpc,
            node2.address,
            SYNC_FROM_PEER_METHOD,
            {"peer": node1.address},
            RPC_TIMEOUT_SECONDS,
        )
        after_sync = get(node2.address, key).found

        return [
            {
                "scenario": "explicit_sync",
                "metric": "found_before_sync",
                "value": before_sync,
                "unit": "boolean",
            },
            {
                "scenario": "explicit_sync",
                "metric": "sync_latency",
                "value": round(sync_elapsed_ms, 3),
                "unit": "ms",
            },
            {
                "scenario": "explicit_sync",
                "metric": "applied_items",
                "value": response.get("applied", 0),
                "unit": "count",
            },
            {
                "scenario": "explicit_sync",
                "metric": "found_after_sync",
                "value": after_sync,
                "unit": "boolean",
            },
        ]
    finally:
        node1.stop()
        node2.stop()


def write_results(output_path: Path, rows: list[dict[str, Any]]) -> None:
    with open(output_path, "w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=["scenario", "metric", "value", "unit"])
        writer.writeheader()
        writer.writerows(rows)


def print_results(rows: list[dict[str, Any]]) -> None:
    print("Benchmark results")
    for row in rows:
        print(
            f"{row['scenario']} | {row['metric']}: "
            f"{row['value']} {row['unit']}"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Run distributed database benchmarks")
    parser.add_argument("--iterations", type=int, default=20, help="PUT operations per latency benchmark")
    parser.add_argument("--output", default="benchmark_results.csv", help="CSV output path")
    args = parser.parse_args()

    rows: list[dict[str, Any]] = []

    with tempfile.TemporaryDirectory(prefix="distributed-kv-benchmark-") as temp_dir:
        data_root = Path(temp_dir)
        rows.extend(single_node_put_benchmark(data_root, args.iterations))
        rows.extend(replicated_put_benchmark(data_root, args.iterations))
        rows.extend(offline_recovery_benchmark(data_root))
        rows.extend(explicit_sync_benchmark(data_root))

    output_path = Path(args.output)
    write_results(output_path, rows)
    print_results(rows)
    print(f"Saved CSV results to {output_path}")


if __name__ == "__main__":
    main()
