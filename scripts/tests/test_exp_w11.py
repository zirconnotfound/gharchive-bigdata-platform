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


APP = "w11-f1-example"
DRIVER = f"{APP}-driver"
STAGE = {"stageId": 8, "attemptId": 0, "status": "ACTIVE", "numTasks": 12,
         "numActiveTasks": 4, "numCompleteTasks": 6, "shuffleWriteBytes": 3200}


def pod(role, name, executor=None, **labels):
    return {
        "metadata": {
            "name": name, "uid": f"uid-{name}", "namespace": "spark",
            "labels": {w11.APP_LABEL: APP, w11.SELECTOR_LABEL: "attempt-1", "spark-role": role,
                       w11.EXECUTOR_LABEL: executor, **labels},
        },
        "status": {"phase": "Running"},
    }


def successful(executor, size=400):
    return {"executorId": executor, "status": "SUCCESS",
            "taskMetrics": {"shuffleWriteMetrics": {"bytesWritten": size}}}


class W11Tests(unittest.TestCase):
    def test_preview_has_reference_and_never_starts_a_process(self):
        with patch.object(sys, "argv", ["exp_w11.py", "f1"]), patch.object(w11.subprocess, "run") as child:
            with contextlib.redirect_stdout(io.StringIO()) as stdout:
                self.assertEqual(w11.main(), 0)
        child.assert_not_called()
        preview = stdout.getvalue()
        self.assertIn("19176192364411936467641", preview)
        self.assertIn("after 50%", preview)
        self.assertIn("image: bdsp/spark:0.11", preview)
        self.assertIn("name: w11-f1-preview", preview)
        self.assertIn("instances: 3", preview)

    def test_e6_explain_manifest_sets_aqe_without_changing_control(self):
        explain = w11.make_manifest("explain", "w11-explain-preview", "off")
        control = w11.make_manifest("control", "w11-control-preview", "on")
        self.assertIn('"--capture-plan", "formatted", "--aqe", "off"', explain)
        self.assertIn("image: bdsp/spark:0.12", explain)
        self.assertIn("image: bdsp/spark:0.11", control)
        self.assertNotIn("--capture-plan", control)
        self.assertNotIn("--aqe", control)

    def test_only_active_shuffle_with_enough_progress_is_qualified(self):
        rows = [STAGE, {**STAGE, "status": "COMPLETE"}, {**STAGE, "numActiveTasks": 0},
                {**STAGE, "shuffleWriteBytes": 0}, {**STAGE, "numCompleteTasks": 5}]
        self.assertEqual(w11.qualified_stages(rows, 50), [STAGE])
        self.assertEqual(w11.qualified_stages(rows, 60), [])

    def test_spark_rest_polls_past_unavailable_ui(self):
        applications = [{"id": "spark-test"}]
        with patch.object(w11, "kubectl", side_effect=["", "<html>Loading</html>", "{}", json.dumps(applications)]):
            self.assertEqual(w11.spark_rest(DRIVER, ""), [])
            self.assertEqual(w11.spark_rest(DRIVER, ""), [])
            self.assertEqual(w11.spark_rest(DRIVER, ""), [])
            self.assertEqual(w11.spark_rest(DRIVER, ""), applications)

    def test_wrong_application_attempt_and_owner_are_ineligible(self):
        driver = pod("driver", DRIVER)
        current = pod("executor", "e1", "1")
        draining = pod("executor", "draining", "2")
        draining["metadata"]["deletionTimestamp"] = "now"
        foreign = pod("executor", "e4", "4", **{w11.APP_LABEL: "another-app"})
        old = pod("executor", "e5", "5", **{w11.SELECTOR_LABEL: "attempt-0"})
        wrong_owner = pod("executor", "e6", "6")
        wrong_owner["metadata"]["ownerReferences"] = [{"kind": "Pod", "uid": "other-driver"}]
        found = w11.eligible_executors([current, foreign, old, wrong_owner, draining], driver, APP)
        self.assertEqual(found, {"1": current})
        self.assertIsNone(w11.pick_executor([successful("5"), successful("1", size=0)], found))

    def test_injection_rechecks_stage_and_deletes_only_owned_producer(self):
        driver = pod("driver", DRIVER)
        first, second, third = [pod("executor", f"e{i}", str(i)) for i in range(1, 4)]
        tasks = [successful("8"), successful("2"), successful("2"), successful("1")]
        path = Path("unused")
        for stages_now, expected_delete in (([STAGE], True), ([], False)):
            with (
                self.subTest(expected_delete=expected_delete),
                patch.object(w11, "kube_json", side_effect=[driver, {"items": [first, second, third]}, second]),
                patch.object(w11, "spark_rest", side_effect=[[STAGE], tasks, stages_now]),
                patch.object(w11, "kubectl") as delete_cmd,
                patch.object(w11, "record") as audit,
            ):
                result = w11.inject(APP, DRIVER, "/spark-test", 50, path)
            if expected_delete:
                delete_cmd.assert_called_once_with("delete", "pod", "e2", "--wait=false")
                self.assertEqual(result["executor"], "2")
                self.assertEqual(audit.call_args_list[0].args[1], "fault_requested")
            else:
                self.assertIsNone(result)
                delete_cmd.assert_not_called()
                audit.assert_not_called()

    def test_recovery_records_loss_and_new_executor_once(self):
        fault = {"executor": "2", "initial_executors": ["1", "2", "3"], "started": 10.0,
                 "loss_observed": False, "replacement_s": None}
        executors = [{"id": "2", "isActive": False}, {"id": "4", "isActive": True}]
        with (
            patch.object(w11, "spark_rest", return_value=executors),
            patch.object(w11.time, "monotonic", return_value=14.0),
            patch.object(w11, "record") as audit,
        ):
            w11.observe_recovery(DRIVER, "/spark-test", fault, Path("unused"))
            w11.observe_recovery(DRIVER, "/spark-test", fault, Path("unused"))
        self.assertTrue(fault["loss_observed"])
        self.assertEqual(fault["replacement_s"], 4.0)
        self.assertEqual([call.args[1] for call in audit.call_args_list], ["executor_lost", "replacement_active"])

    def test_completed_job_passes_control_but_f1_requires_a_fault(self):
        reference = w11.baseline()
        result = {"result_rows": reference["rows"], "fingerprint": reference["fingerprint"], "seconds": 70.0}
        driver_log = "BDSP_RESULT " + json.dumps(result)
        completed = {"status": {"applicationState": {"state": "COMPLETED"}}}
        with tempfile.TemporaryDirectory(dir=w11.ROOT) as folder:
            for mode, expected in (("control", 0), ("f1", 1)):
                name = f"w11-{mode}-completed"
                with (
                    patch.object(w11.sys, "platform", "linux"),
                    patch.object(w11, "OUT", Path(folder)),
                    patch.object(w11, "guard"),
                    patch.object(w11, "kube_json", side_effect=[{"items": []}, completed]),
                    patch.object(w11, "kubectl", side_effect=[w11.CONTEXT, "created", driver_log]) as kube,
                    contextlib.redirect_stdout(io.StringIO()),
                ):
                    self.assertEqual(w11.run(mode, name, "manifest", reference, 50, 10), expected)
                self.assertFalse(any(call.args[0] == "delete" for call in kube.call_args_list))
                summary = json.loads((Path(folder) / name / "result.json").read_text())
                self.assertTrue(summary["fingerprint_match"])
                self.assertEqual(summary["valid"], mode == "control")

    def test_plan_capture_extracts_both_plans_and_stage_profile(self):
        result = {"fingerprint": "demo"}
        profile = {"stageId": 8, "shuffleWriteBytes": 3200}
        log = "\n".join((
            "driver output",
            'BDSP_PLAN {"phase":"initial","line":"initial exchange"}',
            'BDSP_PLAN {"phase":"final","line":"final exchange"}',
            "BDSP_STAGE " + json.dumps(profile),
            "BDSP_RESULT " + json.dumps(result),
        ))
        with tempfile.TemporaryDirectory(dir=w11.ROOT) as folder, patch.object(w11, "kubectl", return_value=log):
            path = Path(folder)
            self.assertEqual(w11.save_driver_log(path, DRIVER), (result, True))
            self.assertEqual((path / "plan-initial.txt").read_text(), "initial exchange\n")
            self.assertEqual((path / "plan-final.txt").read_text(), "final exchange\n")
            self.assertEqual(json.loads((path / "stages.json").read_text()), [profile])


if __name__ == "__main__":
    unittest.main()
