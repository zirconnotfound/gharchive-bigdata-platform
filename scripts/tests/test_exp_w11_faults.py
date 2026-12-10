"""Mocked checks of F2, F3, F4 and the E6 variants: no cluster, no Docker, no network."""
import contextlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import exp_w11 as w11
import exp_w11_trino as f4


APP = "w11-f2-example"
STAGE = {"stageId": 8, "attemptId": 0, "status": "ACTIVE", "numTasks": 12,
         "numActiveTasks": 4, "numCompleteTasks": 6, "shuffleWriteBytes": 3200}


def pod(role, name, node, executor=None):
    return {
        "metadata": {"name": name, "uid": f"uid-{name}", "namespace": "spark",
                     "labels": {w11.APP_LABEL: APP, w11.SELECTOR_LABEL: "attempt-1", "spark-role": role,
                                w11.EXECUTOR_LABEL: executor}},
        "spec": {"nodeName": node},
        "status": {"phase": "Running"},
    }


def system_pod(node, owner="ReplicaSet"):
    return {"metadata": {"ownerReferences": [{"kind": owner}]}, "spec": {"nodeName": node}}


def successful(executor):
    return {"executorId": executor, "status": "SUCCESS",
            "taskMetrics": {"shuffleWriteMetrics": {"bytesWritten": 400}}}


def agent(i):
    return f"k3d-bdsp-agent-{i}"


class NodeFaultTests(unittest.TestCase):
    def test_nodes_with_the_driver_or_a_cluster_service_are_never_stopped(self):
        driver = pod("driver", "d", agent(0))
        system = {"items": [system_pod(agent(1)), system_pod(agent(2), owner="DaemonSet")]}
        with patch.object(w11, "kube_json", return_value=system):
            self.assertEqual(w11.safe_nodes(driver), {agent(2)})

    def test_docker_is_refused_for_anything_but_an_agent_node(self):
        with patch.object(w11.subprocess, "run") as child:
            with self.assertRaises(RuntimeError):
                w11.docker("stop", "k3d-bdsp-server-0")
        child.assert_not_called()

    def test_f2_stops_the_node_of_a_producer_on_a_safe_node(self):
        driver = pod("driver", f"{APP}-driver", agent(0))
        pods = [pod("executor", "e1", agent(0), "1"), pod("executor", "e2", agent(2), "2"),
                pod("executor", "e3", agent(2), "3")]
        tasks = [successful("1"), successful("1"), successful("2")]  # executor 1 shares the driver's node
        stopped: list = []
        with (
            patch.object(w11, "kube_json", side_effect=[driver, {"items": pods}, {"items": []}, pods[1]]),
            patch.object(w11, "spark_rest", side_effect=[[STAGE], tasks, [STAGE]]),
            patch.object(w11, "docker") as docker_cmd,
            patch.object(w11, "kubectl") as kube,
            patch.object(w11, "record"),
        ):
            fault = w11.inject(APP, f"{APP}-driver", "/t", 50, Path("unused"), "f2", stopped)
        docker_cmd.assert_called_once_with("stop", agent(2))
        kube.assert_not_called()
        self.assertEqual(stopped, [agent(2)])
        self.assertEqual((fault["executor"], fault["executors_on_node"]), ("2", ["2", "3"]))
        self.assertEqual(fault["initial_executors"], ["1", "2", "3"])

    def test_node_is_started_again_when_the_run_aborts(self):
        reference = w11.baseline()

        def injected(*args):
            args[-1].append(agent(2))
            raise RuntimeError("docker stop failed")

        with tempfile.TemporaryDirectory(dir=w11.ROOT) as folder:
            with (
                patch.object(w11, "OUT", Path(folder)),
                patch.object(w11, "preflight"),
                patch.object(w11, "kubectl"),
                patch.object(w11, "kube_json", return_value={"status": {"applicationState": {"state": "RUNNING"}}}),
                patch.object(w11, "spark_rest", return_value=[{"id": "spark-1"}]),
                patch.object(w11, "inject", side_effect=injected),
                patch.object(w11, "restore_node", return_value=True) as restore,
                contextlib.redirect_stdout(io.StringIO()),
            ):
                with self.assertRaises(RuntimeError):
                    w11.run("f2", "w11-f2-abort", "manifest", reference, 50, 60)
        self.assertEqual(restore.call_args.args[0], agent(2))


class DriverFaultTests(unittest.TestCase):
    def test_driver_is_killed_only_in_a_write_after_a_committed_batch(self):
        write = {"status": "ACTIVE", "name": "overwritePartitions at x", "stageId": 3}
        scan = {"status": "ACTIVE", "name": "first at x", "stageId": 2}
        done = 'BDSP_BATCH {"batch": "2025-07-07..2025-07-08"}'
        self.assertIsNone(w11.write_stage("parsing", [write], 1))
        self.assertIsNone(w11.write_stage(done, [scan], 1))
        self.assertIsNone(w11.write_stage(done, [{**write, "status": "COMPLETE"}], 1))
        self.assertEqual(w11.write_stage(done, [scan, write], 1), write)
        self.assertIsNone(w11.write_stage(done, [write], 2))

    def test_partial_visibility_is_detected_per_table(self):
        committed = {"rows": 10, "snapshots": [{"total_records": 10}]}
        tables = {"events": committed, "push_events": {"rows": 0, "snapshots": []},
                  "fork_events": {"rows": 12, "snapshots": [{"total_records": 10}]}, "release_events": None}
        self.assertEqual(w11.table_consistency(tables),
                         {"events": True, "push_events": True, "fork_events": False})

    def test_rerun_keeps_the_tables_and_inspection_changes_nothing(self):
        write = w11.parse_manifest("w11-f3-x-write")
        inspect = w11.parse_manifest("w11-f3-x-inspect", workload="inspect")
        rerun = w11.parse_manifest("w11-f3-x-rerun", keep_tables=True)
        self.assertNotIn("--keep-tables", write)
        self.assertIn('"--keep-tables", "1"', rerun)
        self.assertIn('"--workload", "inspect", "--executors", "3"]', inspect)


class VariantTests(unittest.TestCase):
    def test_variant_manifests(self):
        salted = w11.make_manifest("explain", "n", "on", salt=8)
        join = w11.make_manifest("explain", "n", "off", workload="wjoin")
        approx = w11.make_manifest("explain", "n", "on", approx_rsd=0.05)
        self.assertIn('"--salt", "8"', salted)
        self.assertIn('"--workload", "wjoin"', join)
        self.assertIn('"--approx-rsd", "0.05"', approx)

    def test_each_variant_has_its_own_correctness_rule(self):
        reference = {"rows": 5, "fingerprint": "a"}
        exact = {"result_rows": 5, "fingerprint": "a"}
        other = {"result_rows": 5, "fingerprint": "b"}
        self.assertEqual(w11.verdict("wagg", False, exact, reference), (True, True))
        self.assertEqual(w11.verdict("wagg", False, other, reference), (False, False))
        self.assertEqual(w11.verdict("wagg", True, other, reference), (False, False))
        self.assertEqual(w11.verdict("wagg", True, {**other, "approx_error": {"mean_rel": 0.01}}, reference),
                         (True, False))
        self.assertTrue(w11.verdict("wjoin", False, {"result_rows": 9, "gold_rows": 9}, reference)[0])
        self.assertFalse(w11.verdict("wjoin", False, {"result_rows": 9, "gold_rows": 8}, reference)[0])
        self.assertEqual(w11.verdict("wagg", False, None, reference), (False, False))


def reply(state="RUNNING", done=0, total=100, **extra):
    return {"id": "q1", "nextUri": "http://next", "stats": {"state": state, "completedSplits": done,
                                                          "totalSplits": total}, **extra}


class TrinoFaultTests(unittest.TestCase):
    def test_worker_is_killed_once_when_enough_splits_are_done(self):
        replies = [reply("QUEUED"), reply(done=10), reply(done=25), reply(done=60),
                   {"id": "q1", "error": {"errorName": "REMOTE_HOST_GONE", "message": "worker gone"}}]
        seen: list = []
        with patch.object(f4, "call", side_effect=replies):
            outcome = f4.watch("http://x", "SELECT 1", 20, seen.append)
        self.assertEqual(seen, [{"completed_splits": 25, "total_splits": 100}])
        self.assertFalse(outcome["ok"])
        self.assertTrue(outcome["error"].startswith("REMOTE_HOST_GONE"))

    def test_dropped_connection_is_a_failed_query_not_a_crash(self):
        with patch.object(f4, "call", side_effect=[reply(done=50), ConnectionResetError("reset")]):
            outcome = f4.watch("http://x", "SELECT 1", 20, lambda _: None)
        self.assertFalse(outcome["ok"])
        self.assertIn("ConnectionResetError", outcome["error"])

    def test_preview_prints_query_and_reference_without_any_call(self):
        with (patch.object(sys, "argv", ["exp_w11_trino.py"]), patch.object(f4.subprocess, "run") as child,
              patch.object(f4, "call") as http, contextlib.redirect_stdout(io.StringIO()) as stdout):
            self.assertEqual(f4.main(), 0)
        child.assert_not_called()
        http.assert_not_called()
        self.assertIn(f4.reference()["fingerprint"], stdout.getvalue())
        self.assertIn("lake.silver.events", stdout.getvalue())


class FlowTests(unittest.TestCase):
    """The whole F3 and F4 sequences against a fake cluster."""

    def test_f3_kills_inspects_and_reruns(self):
        reference = w11.baseline(w11.PARSE_CONFIG)
        good = {"result_rows": reference["rows"], "fingerprint": reference["fingerprint"]}
        tables = {"events": {"rows": 7, "snapshots": [{"total_records": 7}]}}
        logs = {"write": 'BDSP_BATCH {"batch": "b1"}', "inspect": "BDSP_RESULT " + json.dumps({"tables": tables}),
                "rerun": "BDSP_RESULT " + json.dumps(good)}
        calls: list = []

        def kubectl(*args, stdin=None, check=True):
            calls.append(args)
            return logs[args[1].split("-")[-2]] if args[0] == "logs" else ""

        def wait(name, timeout, on_poll=None):
            if on_poll:
                on_poll()
                return "FAILED"
            return "COMPLETED"

        write_stage = {"status": "ACTIVE", "name": "overwritePartitions at x", "stageId": 4}
        with tempfile.TemporaryDirectory(dir=w11.ROOT) as folder:
            with (
                patch.object(w11, "OUT", Path(folder)), patch.object(w11, "preflight"),
                patch.object(w11, "wait_executors_gone"), patch.object(w11, "wait_application", side_effect=wait),
                patch.object(w11, "kubectl", side_effect=kubectl),
                patch.object(w11, "spark_rest", side_effect=[[{"id": "spark-1"}], [write_stage]]),
                contextlib.redirect_stdout(io.StringIO()),
            ):
                self.assertEqual(w11.run_f3("w11-f3-t", reference, 1, 60), 0)
            summary = json.loads((Path(folder) / "w11-f3-t" / "result.json").read_text())
        self.assertIn(("delete", "pod", "w11-f3-t-write-driver", "--grace-period=0", "--force"), calls)
        self.assertEqual(summary["consistent"], {"events": True})
        self.assertTrue(summary["valid"])

    def test_f4_fails_the_running_query_then_matches_after_resubmission(self):
        ref = f4.reference()
        good = {"ok": True, "rows": ref["rows"], "fingerprint": ref["fingerprint"], "error": None}

        def watch(server, sql, at_percent, inject):
            if at_percent == 101:
                return dict(good)
            inject({"completed_splits": 30, "total_splits": 100})
            return {"ok": False, "error": "REMOTE_HOST_GONE: gone"}

        with tempfile.TemporaryDirectory(dir=w11.ROOT) as folder:
            with (
                patch.object(f4, "OUT", Path(folder)), patch.object(f4.sys, "platform", "linux"),
                patch.object(f4, "ready_workers", return_value=["worker-a", "worker-b"]),
                patch.object(f4, "watch", side_effect=watch), patch.object(f4, "kubectl") as kube,
                patch.object(f4, "wait_workers", return_value=12.0) as readiness,
                contextlib.redirect_stdout(io.StringIO()),
            ):
                self.assertEqual(f4.experiment("http://x", "SELECT 1", ref, 20, "w11-f4-t"), 0)
            summary = json.loads((Path(folder) / "w11-f4-t" / "result.json").read_text())
        kube.assert_called_once_with("delete", "pod", "worker-a", "--grace-period=0", "--force", "--wait=false")
        self.assertEqual([entry.args for entry in readiness.call_args_list],
                         [("http://x", None, 120), ("http://x", "worker-a", 300)])
        self.assertEqual(summary["workers_active_after_s"], 12.0)


if __name__ == "__main__":
    unittest.main()
