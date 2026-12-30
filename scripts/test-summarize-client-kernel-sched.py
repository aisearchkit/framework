#!/usr/bin/env python3
"""Synthetic regression tests for Linux scheduler trace correlation."""
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).with_name("summarize-client-kernel-sched.py")


class KernelSchedulerCorrelationTest(unittest.TestCase):
    def run_fixture(self, go_lines: str, perf_lines: str) -> str:
        with tempfile.TemporaryDirectory(prefix="framework-kernel-sched-test-") as tmp:
            go_path = Path(tmp) / "go.trace.txt"
            perf_path = Path(tmp) / "perf.txt"
            go_path.write_text(go_lines, encoding="utf-8")
            perf_path.write_text(perf_lines, encoding="utf-8")
            result = subprocess.run(
                [sys.executable, str(SCRIPT), str(go_path), str(perf_path)],
                check=True, capture_output=True, text=True,
            )
            return result.stdout

    def test_wakeup_dispatch_netpoll_and_runner_dispatch(self) -> None:
        # M=101/TID 101 performs netpoll; M=202/TID 202 later runs the G.
        output = self.run_fixture(
            """M=101 P=-1 G=0 StateTransition Time=1000800000 GoID=77 Waiting->Runnable
M=202 P=1 G=77 StateTransition Time=1001100000 GoID=77 Runnable->Running
""",
            """worker 101/101 [001] 1.000300000: sched:sched_wakeup: comm=worker pid=101 prio=120 target_cpu=001
worker 101/101 [001] 1.000500000: sched:sched_switch: prev_comm=other prev_pid=303 prev_prio=120 prev_state=S ==> next_comm=worker next_pid=101 next_prio=120
worker 101/101 [001] 1.000900000: sched:sched_switch: prev_comm=worker prev_pid=101 prev_prio=120 prev_state=S ==> next_comm=other next_pid=303 next_prio=120
worker 202/202 [002] 1.000600000: sched:sched_wakeup: comm=worker pid=202 prio=120 target_cpu=002
worker 202/202 [002] 1.000900000: sched:sched_switch: prev_comm=other prev_pid=404 prev_prio=120 prev_state=S ==> next_comm=worker next_pid=202 next_prio=120
""",
        )
        self.assertIn("Netpoll M sched_wakeup -> sched_switch-in: n=1 p50/p95/p99=200.00/200.00/200.00 us", output)
        self.assertIn("Netpoll M switch-in -> Waiting->Runnable: n=1 p50/p95/p99=300.00/300.00/300.00 us", output)
        self.assertIn("Runnable G runner M off-CPU dispatch wait: n=1 p50/p95/p99=300.00/300.00/300.00 us", output)
        self.assertIn("wake-to-run M correlation: same M=0, different M=1, matched=1", output)
        self.assertIn("without P (P=-1)=1/1 (100.0%)", output)

    def test_preempted_netpoll_thread(self) -> None:
        output = self.run_fixture(
            "M=101 P=0 G=0 StateTransition Time=2000500000 GoID=88 Waiting->Runnable\n",
            """worker 101/101 [001] 2.000000000: sched:sched_switch: prev_comm=worker prev_pid=101 prev_prio=120 prev_state=R ==> next_comm=other next_pid=303 next_prio=120
worker 101/101 [001] 2.000250000: sched:sched_switch: prev_comm=other prev_pid=303 prev_prio=120 prev_state=S ==> next_comm=worker next_pid=101 next_prio=120
""",
        )
        self.assertIn("Netpoll M preempted -> sched_switch-in: n=1 p50/p95/p99=250.00/250.00/250.00 us", output)
        self.assertIn("without P (P=-1)=0/1 (0.0%)", output)


if __name__ == "__main__":
    unittest.main()
