
import os
import unittest

from tests.helpers import find_script, start_process, wait_for_path
from tests.scenarios import ClientScenarios


@unittest.skipUnless(hasattr(os, "mkfifo"), "FIFO need Linux")
class StubServerTests(ClientScenarios, unittest.TestCase):
    def start_server(self, server_id, capacity=100, idle=60):
        proc = start_process(find_script("stub_server.py"),
                             [server_id, str(capacity), str(idle)],
                             env={"PINGPONG_DIR": self.bus})
        self.servers.append(proc)
        fifo = os.path.join(self.bus, f"server_{server_id}.fifo")
        self.assertTrue(wait_for_path(fifo))
        return proc


if __name__ == "__main__":
    unittest.main()
